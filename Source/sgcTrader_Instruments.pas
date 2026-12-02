{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Instruments;

{$I sgcVer.inc}

interface

uses
  System.SysUtils, System.SyncObjs, System.Generics.Collections,
  // sgc
  sgcTrader_Decimal, sgcTrader_Types;

type
  { thread-safe instrument registry, readers dominate. An instrument is found
    by BrokerId + unified symbol, or by BrokerId + market kind + native
    symbol: Binance and Bybit use "BTCUSDT" for both the spot pair and the
    linear perpetual. }
  TsgcTraderInstruments = class
  private
    FLock: TLightweightMREW;
    FItems: TDictionary<string, TsgcTraderInstrument>;
    FNative: TDictionary<string, string>;
    FVersion: Int64;
    class function DoKey(const aBrokerId, aSymbol: string): string; static;
    class function DoNativeKey(const aBrokerId: string;
      aKind: TsgcTraderMarketKind; const aNativeSymbol: string): string; static;
  public
    constructor Create;
    destructor Destroy; override;
  public
    procedure AddOrUpdate(const aInstrument: TsgcTraderInstrument);
    { aSymbol is the unified symbol, any case ("btc/usdt" finds "BTC/USDT") }
    function TryGet(const aBrokerId, aSymbol: string;
      out aInstrument: TsgcTraderInstrument): Boolean;
    { aNativeSymbol is case sensitive, as the venue sends it }
    function TryGetByNative(const aBrokerId: string;
      aKind: TsgcTraderMarketKind; const aNativeSymbol: string;
      out aInstrument: TsgcTraderInstrument): Boolean;
    function Count: Integer;
    procedure Clear(const aBrokerId: string);
    { copy of the instruments of one broker, in no particular order }
    function List(const aBrokerId: string): TArray<TsgcTraderInstrument>;
    { moves on every AddOrUpdate and on every Clear that removed an
      instrument: a reader compares it with the version it read last }
    function Version: Int64;
    { the unified symbols of one broker, sorted, and the version they
      belong to, both taken under the lock }
    function Symbols(const aBrokerId: string; out aVersion: Int64)
      : TArray<string>;
  public
    { CCXT style precision helpers; a zero tick or step leaves the value
      unchanged }
    class function PriceToPrecision(const aInstrument: TsgcTraderInstrument;
      const aValue: TsgcTraderDecimal; aMode: TsgcTraderRoundMode = trmNearest)
      : TsgcTraderDecimal; static;
    class function QtyToPrecision(const aInstrument: TsgcTraderInstrument;
      const aValue: TsgcTraderDecimal): TsgcTraderDecimal; static;
    { checks price and quantity are positive and aligned to PriceTick and
      LotStep, MinQty, MaxQty (when non zero) and MinNotional (Price * Qty,
      computed exactly) }
    class function Validate(const aInstrument: TsgcTraderInstrument;
      const aPrice, aQty: TsgcTraderDecimal; out aReason: string)
      : Boolean; static;
  end;

implementation

type
  TsgcU128 = array [0 .. 3] of Cardinal; // little endian 32 bit limbs

const
  CS_POW10: array [0 .. 18] of Int64 = (1, 10, 100, 1000, 10000, 100000,
    1000000, 10000000, 100000000, 1000000000, 10000000000, 100000000000,
    1000000000000, 10000000000000, 100000000000000, 1000000000000000,
    10000000000000000, 100000000000000000, 1000000000000000000);

procedure DoU128Mul(A, B: UInt64; out aResult: TsgcU128);
var
  vA0, vA1, vB0, vB1, vP00, vP01, vP10, vP11, vSum: UInt64;
begin
  vA0 := A and $FFFFFFFF;
  vA1 := A shr 32;
  vB0 := B and $FFFFFFFF;
  vB1 := B shr 32;
  vP00 := vA0 * vB0;
  vP01 := vA0 * vB1;
  vP10 := vA1 * vB0;
  vP11 := vA1 * vB1;
  aResult[0] := Cardinal(vP00 and $FFFFFFFF);
  vSum := (vP00 shr 32) + (vP01 and $FFFFFFFF) + (vP10 and $FFFFFFFF);
  aResult[1] := Cardinal(vSum and $FFFFFFFF);
  vSum := (vSum shr 32) + (vP01 shr 32) + (vP10 shr 32) + (vP11 and $FFFFFFFF);
  aResult[2] := Cardinal(vSum and $FFFFFFFF);
  vSum := (vSum shr 32) + (vP11 shr 32);
  aResult[3] := Cardinal(vSum and $FFFFFFFF);
end;

// floor division by aDivisor (1..10^9)
procedure DoU128Div(var aValue: TsgcU128; aDivisor: Cardinal);
var
  i: Integer;
  vRemainder, vCurrent: UInt64;
begin
  vRemainder := 0;
  for i := 3 downto 0 do
  begin
    vCurrent := (vRemainder shl 32) or aValue[i];
    aValue[i] := Cardinal(vCurrent div aDivisor);
    vRemainder := vCurrent mod aDivisor;
  end;
end;

function DoU128AtLeast(const aValue: TsgcU128; aMin: UInt64): Boolean;
begin
  if (aValue[3] <> 0) or (aValue[2] <> 0) then
    Result := True
  else
    Result := ((UInt64(aValue[1]) shl 32) or aValue[0]) >= aMin;
end;

// aPrice * aQty >= aMin, exact; all three positive
function DoNotionalAtLeast(const aPrice, aQty, aMin: TsgcTraderDecimal)
  : Boolean;
var
  vProduct: TsgcU128;
  vScale, vShift, vStep: Integer;
  vPow, vMin: Int64;
begin
  // Price * Qty = vProduct / 10^vScale, vProduct up to 126 bits
  DoU128Mul(UInt64(aPrice.Mantissa), UInt64(aQty.Mantissa), vProduct);
  vScale := aPrice.Scale + aQty.Scale;
  if vScale >= aMin.Scale then
  begin
    // floor(vProduct / 10^vShift) >= aMin.Mantissa, aMin.Mantissa integer
    vShift := vScale - aMin.Scale;
    while vShift > 0 do
    begin
      vStep := vShift;
      if vStep > 9 then
        vStep := 9;
      DoU128Div(vProduct, Cardinal(CS_POW10[vStep]));
      Dec(vShift, vStep);
    end;
    Result := DoU128AtLeast(vProduct, UInt64(aMin.Mantissa));
  end
  else
  begin
    // vProduct >= ceil(aMin.Mantissa / 10^vShift), vProduct integer
    vPow := CS_POW10[aMin.Scale - vScale];
    vMin := aMin.Mantissa div vPow;
    if aMin.Mantissa mod vPow <> 0 then
      Inc(vMin);
    Result := DoU128AtLeast(vProduct, UInt64(vMin));
  end;
end;

constructor TsgcTraderInstruments.Create;
begin
  inherited Create;
  FItems := TDictionary<string, TsgcTraderInstrument>.Create;
  FNative := TDictionary<string, string>.Create;
end;

destructor TsgcTraderInstruments.Destroy;
begin
  FreeAndNil(FNative);
  FreeAndNil(FItems);
  inherited;
end;

class function TsgcTraderInstruments.DoKey(const aBrokerId,
  aSymbol: string): string;
begin
  Result := aBrokerId + '|' + UpperCase(aSymbol);
end;

class function TsgcTraderInstruments.DoNativeKey(const aBrokerId: string;
  aKind: TsgcTraderMarketKind; const aNativeSymbol: string): string;
begin
  Result := aBrokerId + '|' + Char(Ord('0') + Ord(aKind)) + '|' + aNativeSymbol;
end;

procedure TsgcTraderInstruments.AddOrUpdate(const aInstrument
  : TsgcTraderInstrument);
var
  vKey, vOldNativeKey, vMapped: string;
  vOld: TsgcTraderInstrument;
begin
  if (aInstrument.BrokerId = '') or (aInstrument.Symbol.Base = '') or
    (aInstrument.Symbol.Quote = '') then
    raise EArgumentException.Create
      ('an instrument needs a BrokerId and a unified symbol');
  vKey := DoKey(aInstrument.BrokerId, aInstrument.Symbol.ToString);
  FLock.BeginWrite;
  try
    if FItems.TryGetValue(vKey, vOld) and (vOld.NativeSymbol <> '') then
    begin
      vOldNativeKey := DoNativeKey(vOld.BrokerId, vOld.Kind, vOld.NativeSymbol);
      if FNative.TryGetValue(vOldNativeKey, vMapped) and (vMapped = vKey) then
        FNative.Remove(vOldNativeKey);
    end;
    FItems.AddOrSetValue(vKey, aInstrument);
    Inc(FVersion);
    if aInstrument.NativeSymbol <> '' then
      FNative.AddOrSetValue(DoNativeKey(aInstrument.BrokerId, aInstrument.Kind,
        aInstrument.NativeSymbol), vKey);
  finally
    FLock.EndWrite;
  end;
end;

function TsgcTraderInstruments.TryGet(const aBrokerId, aSymbol: string;
  out aInstrument: TsgcTraderInstrument): Boolean;
var
  vKey: string;
begin
  vKey := DoKey(aBrokerId, aSymbol);
  FLock.BeginRead;
  try
    Result := FItems.TryGetValue(vKey, aInstrument);
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderInstruments.TryGetByNative(const aBrokerId: string;
  aKind: TsgcTraderMarketKind; const aNativeSymbol: string;
  out aInstrument: TsgcTraderInstrument): Boolean;
var
  vNativeKey, vKey: string;
begin
  vNativeKey := DoNativeKey(aBrokerId, aKind, aNativeSymbol);
  FLock.BeginRead;
  try
    Result := FNative.TryGetValue(vNativeKey, vKey) and
      FItems.TryGetValue(vKey, aInstrument);
  finally
    FLock.EndRead;
  end;
  if not Result then
    aInstrument := Default (TsgcTraderInstrument);
end;

function TsgcTraderInstruments.Count: Integer;
begin
  FLock.BeginRead;
  try
    Result := FItems.Count;
  finally
    FLock.EndRead;
  end;
end;

procedure TsgcTraderInstruments.Clear(const aBrokerId: string);
var
  vPair: TPair<string, TsgcTraderInstrument>;
  vKeys: TList<string>;
  vKey, vNativeKey, vMapped: string;
  vItem: TsgcTraderInstrument;
begin
  vKeys := TList<string>.Create;
  try
    FLock.BeginWrite;
    try
      for vPair in FItems do
        if vPair.Value.BrokerId = aBrokerId then
          vKeys.Add(vPair.Key);
      for vKey in vKeys do
      begin
        vItem := FItems[vKey];
        if vItem.NativeSymbol <> '' then
        begin
          vNativeKey := DoNativeKey(vItem.BrokerId, vItem.Kind,
            vItem.NativeSymbol);
          if FNative.TryGetValue(vNativeKey, vMapped) and (vMapped = vKey) then
            FNative.Remove(vNativeKey);
        end;
        FItems.Remove(vKey);
      end;
      if vKeys.Count > 0 then
        Inc(FVersion);
    finally
      FLock.EndWrite;
    end;
  finally
    vKeys.Free;
  end;
end;

function TsgcTraderInstruments.List(const aBrokerId: string)
  : TArray<TsgcTraderInstrument>;
var
  vPair: TPair<string, TsgcTraderInstrument>;
  vCount: Integer;
begin
  FLock.BeginRead;
  try
    SetLength(Result, FItems.Count);
    vCount := 0;
    for vPair in FItems do
      if vPair.Value.BrokerId = aBrokerId then
      begin
        Result[vCount] := vPair.Value;
        Inc(vCount);
      end;
  finally
    FLock.EndRead;
  end;
  SetLength(Result, vCount);
end;

function TsgcTraderInstruments.Version: Int64;
begin
  FLock.BeginRead;
  try
    Result := FVersion;
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderInstruments.Symbols(const aBrokerId: string;
  out aVersion: Int64): TArray<string>;
var
  vPair: TPair<string, TsgcTraderInstrument>;
  vCount: Integer;
begin
  FLock.BeginRead;
  try
    aVersion := FVersion;
    SetLength(Result, FItems.Count);
    vCount := 0;
    for vPair in FItems do
      if vPair.Value.BrokerId = aBrokerId then
      begin
        Result[vCount] := vPair.Value.Symbol.ToString;
        Inc(vCount);
      end;
  finally
    FLock.EndRead;
  end;
  SetLength(Result, vCount);
  TArray.Sort<string>(Result);
end;

class function TsgcTraderInstruments.PriceToPrecision(const aInstrument
  : TsgcTraderInstrument; const aValue: TsgcTraderDecimal;
  aMode: TsgcTraderRoundMode): TsgcTraderDecimal;
begin
  if aInstrument.PriceTick.Sign > 0 then
    Result := aValue.RoundToStep(aInstrument.PriceTick, aMode)
  else
    Result := aValue;
end;

class function TsgcTraderInstruments.QtyToPrecision(const aInstrument
  : TsgcTraderInstrument; const aValue: TsgcTraderDecimal): TsgcTraderDecimal;
begin
  if aInstrument.LotStep.Sign > 0 then
    Result := aValue.RoundToStep(aInstrument.LotStep, trmFloor)
  else
    Result := aValue;
end;

class function TsgcTraderInstruments.Validate(const aInstrument
  : TsgcTraderInstrument; const aPrice, aQty: TsgcTraderDecimal;
  out aReason: string): Boolean;
var
  vTicks: Int64;
begin
  aReason := '';
  Result := False;
  if aQty.Sign <= 0 then
    aReason := Format('quantity %s must be positive', [aQty.ToString])
  else if aPrice.Sign <= 0 then
    aReason := Format('price %s must be positive', [aPrice.ToString])
  else if (aInstrument.PriceTick.Sign > 0) and
    not aPrice.TryToTicks(aInstrument.PriceTick, vTicks) then
    aReason := Format('price %s is not a multiple of the price tick %s',
      [aPrice.ToString, aInstrument.PriceTick.ToString])
  else if (aInstrument.LotStep.Sign > 0) and
    not aQty.TryToTicks(aInstrument.LotStep, vTicks) then
    aReason := Format('quantity %s is not a multiple of the lot step %s',
      [aQty.ToString, aInstrument.LotStep.ToString])
  else if (aInstrument.MinQty.Sign > 0) and (aQty < aInstrument.MinQty) then
    aReason := Format('quantity %s is below the minimum %s',
      [aQty.ToString, aInstrument.MinQty.ToString])
  else if (aInstrument.MaxQty.Sign > 0) and (aQty > aInstrument.MaxQty) then
    aReason := Format('quantity %s is above the maximum %s',
      [aQty.ToString, aInstrument.MaxQty.ToString])
  else if (aInstrument.MinNotional.Sign > 0) and not DoNotionalAtLeast(aPrice,
    aQty, aInstrument.MinNotional) then
    aReason := Format('notional %s x %s is below the minimum notional %s',
      [aPrice.ToString, aQty.ToString, aInstrument.MinNotional.ToString])
  else
    Result := True;
end;

end.
