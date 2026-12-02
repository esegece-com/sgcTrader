{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Risk;

{$I sgcVer.inc}

interface

uses
  System.SysUtils, System.SyncObjs, System.Generics.Collections,
  System.DateUtils,
  // sgc
  sgcTrader_Decimal, sgcTrader_Types, sgcTrader_Instruments;

const
  CS_SGCTRADER_DOUBLE_SUBMIT_MS = 3000;

type
  { current time, Int64 milliseconds UTC epoch }
  TsgcTraderRiskClock = TFunc<Int64>;

  { notionals are in the quote currency; 0 switches a limit off }
  TsgcTraderRiskLimits = record
    MaxOrderNotional: Double;
    MaxPositionNotional: Double;
    { limit and stop prices against the reference price, in percent }
    MaxPriceDeviationPct: Double;
    ConfirmAboveNotional: Double;
    DoubleSubmitWindowMs: Int64;
    { kill switch }
    TradingLocked: Boolean;
  public
    { every limit off, DoubleSubmitWindowMs = 3000, unlocked }
    class function CreateDefault: TsgcTraderRiskLimits; static;
  end;

  TsgcTraderRiskContext = record
    Instrument: TsgcTraderInstrument;
    { mark price for perpetuals, last price for spot; 0 = unknown }
    ReferencePrice: TsgcTraderDecimal;
    { signed position in base units, long positive }
    PositionQty: TsgcTraderDecimal;
    { the user already confirmed this order }
    IsConfirmed: Boolean;
  end;

  TsgcTraderRiskCode = (rcAllow, rcConfirm, rcBlock);

  TsgcTraderRiskResult = record
    Code: TsgcTraderRiskCode;
    Reason: string;
  end;

  { pre-trade risk guard. Thread safe: every method may be called from any
    thread.

    Check evaluates, in this order: locked; instrument (status and
    TsgcTraderInstruments.Validate); price deviation; max order notional;
    resulting position notional; reduce-only; double submit; confirm above
    notional. The first failing rule decides. Block rules are not lifted by
    IsConfirmed; the two confirm rules are. An order that is allowed is
    remembered for the double submit window. Any internal error blocks. }
  TsgcTraderRiskGuard = class
  private
    FLock: TCriticalSection;
    FClock: TsgcTraderRiskClock;
    FLimits: TsgcTraderRiskLimits;
    FRecent: TDictionary<string, Int64>;
    function DoNow: Int64;
    function DoBlockRules(const aOrder: TsgcTraderOrder;
      const aCtx: TsgcTraderRiskContext; out aNotional: Double)
      : TsgcTraderRiskResult;
    procedure DoPrune(aNow: Int64);
    function GetLimits: TsgcTraderRiskLimits;
    procedure SetLimits(const aValue: TsgcTraderRiskLimits);
  public
    { aClock nil uses the system clock (UTC) }
    constructor Create(const aClock: TsgcTraderRiskClock = nil);
    destructor Destroy; override;
    function Check(const aOrder: TsgcTraderOrder;
      const aCtx: TsgcTraderRiskContext): TsgcTraderRiskResult;
    procedure LockTrading;
    procedure UnlockTrading;
    function IsLocked: Boolean;
    { setting the limits never unlocks trading: TradingLocked = True locks,
      False keeps the current state; only UnlockTrading unlocks }
    property Limits: TsgcTraderRiskLimits read GetLimits write SetLimits;
  end;

implementation

function DoUtcNowMs: Int64;
begin
  Result := MilliSecondsBetween(TTimeZone.Local.ToUniversalTime(Now),
    UnixDateDelta);
end;

function DoResult(aCode: TsgcTraderRiskCode; const aReason: string)
  : TsgcTraderRiskResult;
begin
  Result.Code := aCode;
  Result.Reason := aReason;
end;

function DoFmt(aValue: Double): string;
begin
  Result := FloatToStrF(aValue, ffFixed, 18, 2, TFormatSettings.Invariant);
end;

{ |aPrice - aRef| / aRef * 100 > aMaxPct, without dividing }
function DoDeviates(const aPrice, aRef: TsgcTraderDecimal;
  aMaxPct: Double): Boolean;
begin
  Result := (aPrice - aRef).Abs.ToDouble * 100 > aMaxPct * aRef.ToDouble;
end;

function DoOrderKey(const aOrder: TsgcTraderOrder): string;
begin
  Result := UpperCase(aOrder.Symbol) + '|' + IntToStr(Ord(aOrder.Side)) + '|' +
    IntToStr(Ord(aOrder.OrderType)) + '|' + aOrder.Qty.ToString + '|' +
    aOrder.Price.ToString + '|' + aOrder.StopPrice.ToString;
end;

class function TsgcTraderRiskLimits.CreateDefault: TsgcTraderRiskLimits;
begin
  Result.MaxOrderNotional := 0;
  Result.MaxPositionNotional := 0;
  Result.MaxPriceDeviationPct := 0;
  Result.ConfirmAboveNotional := 0;
  Result.DoubleSubmitWindowMs := CS_SGCTRADER_DOUBLE_SUBMIT_MS;
  Result.TradingLocked := False;
end;

constructor TsgcTraderRiskGuard.Create(const aClock: TsgcTraderRiskClock);
begin
  inherited Create;
  FLock := TCriticalSection.Create;
  FClock := aClock;
  FLimits := TsgcTraderRiskLimits.CreateDefault;
  FRecent := TDictionary<string, Int64>.Create;
end;

destructor TsgcTraderRiskGuard.Destroy;
begin
  FRecent.Free;
  FLock.Free;
  inherited;
end;

function TsgcTraderRiskGuard.DoNow: Int64;
begin
  if Assigned(FClock) then
    Result := FClock()
  else
    Result := DoUtcNowMs;
end;

procedure TsgcTraderRiskGuard.DoPrune(aNow: Int64);
var
  vPair: TPair<string, Int64>;
  vKeys: TArray<string>;
  vKey: string;
begin
  vKeys := nil;
  for vPair in FRecent do
    if (FLimits.DoubleSubmitWindowMs <= 0) or
      (aNow - vPair.Value >= FLimits.DoubleSubmitWindowMs) then
      vKeys := vKeys + [vPair.Key];
  for vKey in vKeys do
    FRecent.Remove(vKey);
end;

{ rules 1 to 6, all of them block; rcAllow when every rule passes }
function TsgcTraderRiskGuard.DoBlockRules(const aOrder: TsgcTraderOrder;
  const aCtx: TsgcTraderRiskContext; out aNotional: Double)
  : TsgcTraderRiskResult;
var
  vPrice, vNewPos: TsgcTraderDecimal;
  vReason: string;
  vTicks: Int64;
begin
  aNotional := 0;
  // 1. kill switch
  if FLimits.TradingLocked then
    Exit(DoResult(rcBlock, 'trading is locked'));
  // 2. instrument
  if aCtx.Instrument.Status <> tisTrading then
    Exit(DoResult(rcBlock, 'instrument is not trading'));
  case aOrder.OrderType of
    totMarket:
      begin
        if aCtx.ReferencePrice.Sign <= 0 then
          Exit(DoResult(rcBlock, 'no reference price for a market order'));
        vPrice := TsgcTraderInstruments.PriceToPrecision(aCtx.Instrument,
          aCtx.ReferencePrice);
      end;
    totStopMarket, totTakeProfitMarket:
      vPrice := aOrder.StopPrice;
  else
    vPrice := aOrder.Price;
  end;
  if not TsgcTraderInstruments.Validate(aCtx.Instrument, vPrice, aOrder.Qty,
    vReason) then
    Exit(DoResult(rcBlock, vReason));
  if aOrder.OrderType in [totStopLimit, totTakeProfitLimit] then
  begin
    if aOrder.StopPrice.Sign <= 0 then
      Exit(DoResult(rcBlock, Format('stop price %s must be positive',
        [aOrder.StopPrice.ToString])));
    if (aCtx.Instrument.PriceTick.Sign > 0) and not aOrder.StopPrice.TryToTicks
      (aCtx.Instrument.PriceTick, vTicks) then
      Exit(DoResult(rcBlock,
        Format('stop price %s is not a multiple of the price tick %s',
        [aOrder.StopPrice.ToString, aCtx.Instrument.PriceTick.ToString])));
  end;
  // 3. price deviation (market orders use the reference price itself)
  if (FLimits.MaxPriceDeviationPct > 0) and (aOrder.OrderType <> totMarket) then
  begin
    if aCtx.ReferencePrice.Sign <= 0 then
      Exit(DoResult(rcBlock, 'no reference price for the deviation check'));
    if (aOrder.OrderType in [totLimit, totStopLimit, totTakeProfitLimit]) and
      DoDeviates(aOrder.Price, aCtx.ReferencePrice, FLimits.MaxPriceDeviationPct)
    then
      Exit(DoResult(rcBlock,
        Format('limit price %s is more than %s%% away from the reference %s',
        [aOrder.Price.ToString, DoFmt(FLimits.MaxPriceDeviationPct),
        aCtx.ReferencePrice.ToString])));
    if (aOrder.OrderType in [totStopMarket, totStopLimit, totTakeProfitMarket,
      totTakeProfitLimit]) and DoDeviates(aOrder.StopPrice, aCtx.ReferencePrice,
      FLimits.MaxPriceDeviationPct) then
      Exit(DoResult(rcBlock,
        Format('stop price %s is more than %s%% away from the reference %s',
        [aOrder.StopPrice.ToString, DoFmt(FLimits.MaxPriceDeviationPct),
        aCtx.ReferencePrice.ToString])));
  end;
  // 4. order notional
  aNotional := vPrice.ToDouble * aOrder.Qty.ToDouble;
  if (FLimits.MaxOrderNotional > 0) and (aNotional > FLimits.MaxOrderNotional)
  then
    Exit(DoResult(rcBlock, Format('order notional %s is above the maximum %s',
      [DoFmt(aNotional), DoFmt(FLimits.MaxOrderNotional)])));
  // 5. resulting position notional, only when the exposure grows
  if FLimits.MaxPositionNotional > 0 then
  begin
    if aOrder.Side = tsBuy then
      vNewPos := aCtx.PositionQty + aOrder.Qty
    else
      vNewPos := aCtx.PositionQty - aOrder.Qty;
    if (vNewPos.Abs > aCtx.PositionQty.Abs) and
      (vNewPos.Abs.ToDouble * vPrice.ToDouble > FLimits.MaxPositionNotional)
    then
      Exit(DoResult(rcBlock,
        Format('position notional %s would be above the maximum %s',
        [DoFmt(vNewPos.Abs.ToDouble * vPrice.ToDouble),
        DoFmt(FLimits.MaxPositionNotional)])));
  end;
  // 6. reduce-only
  if aOrder.ReduceOnly then
  begin
    if aCtx.PositionQty.IsZero then
      Exit(DoResult(rcBlock, 'reduce-only order with no open position'));
    if ((aOrder.Side = tsBuy) and (aCtx.PositionQty.Sign > 0)) or
      ((aOrder.Side = tsSell) and (aCtx.PositionQty.Sign < 0)) then
      Exit(DoResult(rcBlock, 'reduce-only order would increase the position'));
    if aOrder.Qty > aCtx.PositionQty.Abs then
      Exit(DoResult(rcBlock, Format('reduce-only quantity %s is above the ' +
        'position size %s', [aOrder.Qty.ToString,
        aCtx.PositionQty.Abs.ToString])));
  end;
  Result := DoResult(rcAllow, '');
end;

function TsgcTraderRiskGuard.Check(const aOrder: TsgcTraderOrder;
  const aCtx: TsgcTraderRiskContext): TsgcTraderRiskResult;
var
  vNotional: Double;
  vNow, vLast: Int64;
  vKey: string;
begin
  FLock.Enter;
  try
    try
      Result := DoBlockRules(aOrder, aCtx, vNotional);
      if Result.Code <> rcAllow then
        Exit;
      vNow := DoNow;
      DoPrune(vNow);
      vKey := DoOrderKey(aOrder);
      if not aCtx.IsConfirmed then
      begin
        // 7. double submit
        if (FLimits.DoubleSubmitWindowMs > 0) and
          FRecent.TryGetValue(vKey, vLast) and
          (vNow - vLast < FLimits.DoubleSubmitWindowMs) then
          Exit(DoResult(rcConfirm, Format('same order sent %d ms ago',
            [vNow - vLast])));
        // 8. confirm above notional
        if (FLimits.ConfirmAboveNotional > 0) and
          (vNotional > FLimits.ConfirmAboveNotional) then
          Exit(DoResult(rcConfirm, Format('order notional %s is above %s',
            [DoFmt(vNotional), DoFmt(FLimits.ConfirmAboveNotional)])));
      end;
      if FLimits.DoubleSubmitWindowMs > 0 then
        FRecent.AddOrSetValue(vKey, vNow);
      Result := DoResult(rcAllow, '');
    except
      on E: Exception do
        Result := DoResult(rcBlock, 'risk check failed: ' + E.Message);
    end;
  finally
    FLock.Leave;
  end;
end;

procedure TsgcTraderRiskGuard.LockTrading;
begin
  FLock.Enter;
  try
    FLimits.TradingLocked := True;
  finally
    FLock.Leave;
  end;
end;

procedure TsgcTraderRiskGuard.UnlockTrading;
begin
  FLock.Enter;
  try
    FLimits.TradingLocked := False;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderRiskGuard.IsLocked: Boolean;
begin
  FLock.Enter;
  try
    Result := FLimits.TradingLocked;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderRiskGuard.GetLimits: TsgcTraderRiskLimits;
begin
  FLock.Enter;
  try
    Result := FLimits;
  finally
    FLock.Leave;
  end;
end;

procedure TsgcTraderRiskGuard.SetLimits(const aValue: TsgcTraderRiskLimits);
var
  vLocked: Boolean;
begin
  FLock.Enter;
  try
    vLocked := FLimits.TradingLocked or aValue.TradingLocked;
    FLimits := aValue;
    FLimits.TradingLocked := vLocked;
  finally
    FLock.Leave;
  end;
end;

end.
