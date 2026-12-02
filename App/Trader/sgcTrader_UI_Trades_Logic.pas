{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_Trades_Logic;

{$I sgcVer.inc}
{ the logic of the trades tape, without VCL: the bounded tape (newest first),
  the dedupe of the hub snapshots, the large trade rule, the price and time
  texts and the up / down colours shared by the market panels.

  Dedupe: the hub returns the newest CS_SGCTRADER_HUB_TRADES trades of the
  broker, newest first, each one with the venue trade id and the trade time
  (ms). A trade is new when its time is after the newest time of the tape, or
  equal to it and its key (the trade id; time, price, size and side when the
  venue gives no id) is not one of the keys of that millisecond. Older
  trades are already on the tape. }

interface

uses
  System.SysUtils, System.DateUtils, System.Generics.Collections,
  // sgc
  sgcUICore_Canvas, sgcUICore_Theme, sgcTrader_Decimal, sgcTrader_Types;

const
  CS_TRADER_TAPE_ROWS = 200;
  { a trade is large when its size is above this multiple of the average size
    of the trades on the tape }
  CS_TRADER_TAPE_LARGE_FACTOR = 5.0;
  { no trade is large before the tape holds this many trades }
  CS_TRADER_TAPE_LARGE_MIN_SAMPLES = 20;
  { the price change flash of the market panels }
  CS_TRADER_FLASH_MS = 250;

type
  TsgcTraderTapeRow = record
    Key: string;
    Time: Int64;
    Price: TsgcTraderDecimal;
    Qty: TsgcTraderDecimal;
    Side: TsgcTraderSide;
    Large: Boolean;
  end;

  { the trades of one symbol, newest first, at most Capacity rows }
  TsgcTraderTape = class
  private
    FRows: TArray<TsgcTraderTapeRow>;
    FNext: Integer;
    FCount: Integer;
    FQtySum: Double;
    FLastTime: Int64;
    FLastKeys: TList<string>;
    FFactor: Double;
    FMinSamples: Integer;
    function GetCapacity: Integer;
    function GetRow(aIndex: Integer): TsgcTraderTapeRow;
    procedure DoAdd(const aRow: TsgcTraderTapeRow);
  public
    constructor Create(aCapacity: Integer = CS_TRADER_TAPE_ROWS);
    destructor Destroy; override;
    procedure Clear;
    { aTrades newest first (as the hub returns them); adds the trades that
      are not on the tape yet and returns how many }
    function Merge(const aTrades: TArray<TsgcTraderTrade>): Integer;
    { the average size of the trades on the tape, 0 when empty }
    function AverageQty: Double;
    property Capacity: Integer read GetCapacity;
    property Count: Integer read FCount;
    { 0 is the newest }
    property Rows[aIndex: Integer]: TsgcTraderTapeRow read GetRow; default;
    property LargeFactor: Double read FFactor write FFactor;
    property LargeMinSamples: Integer read FMinSamples write FMinSamples;
  end;

  { the colours of a move, from one place so a colour blind preset can
    replace them later }
  TsgcTraderMoveColors = record
    Up: TsgcUIColor;
    Down: TsgcUIColor;
  end;

function sgcTraderTradeKey(const aTrade: TsgcTraderTrade): string;
function sgcTraderLargeTradeThreshold(aAverage, aFactor: Double): Double;
{ False while fewer than aMinSamples trades make the average }
function sgcTraderIsLargeTrade(aQty, aAverage: Double; aSamples: Integer;
  aFactor: Double; aMinSamples: Integer): Boolean;
{ the decimals of a tick or lot step ('0.01000' is 2), -1 for a zero step }
function sgcTraderStepDecimals(const aStep: TsgcTraderDecimal): Integer;
{ aDecimals < 0 keeps the value as it came from the venue }
function sgcTraderDecimalText(const aValue: TsgcTraderDecimal;
  aDecimals: Integer): string;
{ the local time of a unix time in ms, hh:nn:ss or hh:nn:ss.zzz }
function sgcTraderTapeTime(aUnixMs: Int64; aWithMs: Boolean): string;
function sgcTraderMoveColors(aDark: Boolean): TsgcTraderMoveColors;
{ aFrom mixed with aTo, aAmount 0 (aFrom) .. 1 (aTo), opaque }
function sgcTraderBlend(aFrom, aTo: TsgcUIColor; aAmount: Double): TsgcUIColor;
{ True for a background darker than mid grey (the theme has no dark flag) }
function sgcTraderIsDarkColor(aColor: TsgcUIColor): Boolean;

implementation

function sgcTraderIsDarkColor(aColor: TsgcUIColor): Boolean;
begin
  Result := (((aColor shr 16) and $FF) * 299 + ((aColor shr 8) and $FF) * 587 +
    (aColor and $FF) * 114) < 128000;
end;

function sgcTraderTradeKey(const aTrade: TsgcTraderTrade): string;
begin
  if aTrade.TradeId <> '' then
    Result := aTrade.TradeId
  else
    Result := IntToStr(aTrade.Time) + '|' + aTrade.Price.ToString + '|' +
      aTrade.Qty.ToString + '|' + IntToStr(Ord(aTrade.Side));
end;

function sgcTraderLargeTradeThreshold(aAverage, aFactor: Double): Double;
begin
  Result := aAverage * aFactor;
end;

function sgcTraderIsLargeTrade(aQty, aAverage: Double; aSamples: Integer;
  aFactor: Double; aMinSamples: Integer): Boolean;
begin
  Result := (aSamples >= aMinSamples) and (aAverage > 0) and
    (aQty > sgcTraderLargeTradeThreshold(aAverage, aFactor));
end;

function sgcTraderStepDecimals(const aStep: TsgcTraderDecimal): Integer;
var
  vMantissa: Int64;
begin
  vMantissa := Abs(aStep.Mantissa);
  if vMantissa = 0 then
    Exit(-1);
  Result := aStep.Scale;
  while (Result > 0) and (vMantissa mod 10 = 0) do
  begin
    vMantissa := vMantissa div 10;
    Dec(Result);
  end;
end;

function sgcTraderDecimalText(const aValue: TsgcTraderDecimal;
  aDecimals: Integer): string;
begin
  if aDecimals < 0 then
    Result := aValue.ToString
  else
    Result := aValue.ToStringScale(aDecimals);
end;

function sgcTraderTapeTime(aUnixMs: Int64; aWithMs: Boolean): string;
var
  vTime: TDateTime;
  vMs: Int64;
begin
  vMs := aUnixMs mod 1000;
  if vMs < 0 then
    vMs := vMs + 1000;
  vTime := UnixToDateTime((aUnixMs - vMs) div 1000, False);
  if aWithMs then
    Result := FormatDateTime('hh:nn:ss', vTime) + '.' + Format('%.3d', [vMs])
  else
    Result := FormatDateTime('hh:nn:ss', vTime);
end;

function sgcTraderMoveColors(aDark: Boolean): TsgcTraderMoveColors;
begin
  if aDark then
  begin
    Result.Up := sgcUIARGB(255, 46, 189, 133);
    Result.Down := sgcUIARGB(255, 246, 70, 93);
  end
  else
  begin
    Result.Up := sgcUIARGB(255, 0, 135, 90);
    Result.Down := sgcUIARGB(255, 207, 32, 47);
  end;
end;

function sgcTraderBlend(aFrom, aTo: TsgcUIColor; aAmount: Double): TsgcUIColor;

  function DoMix(aShift: Integer): Byte;
  var
    vFrom, vTo: Integer;
  begin
    vFrom := (aFrom shr aShift) and $FF;
    vTo := (aTo shr aShift) and $FF;
    Result := Byte(vFrom + Round((vTo - vFrom) * aAmount));
  end;

begin
  if aAmount < 0 then
    aAmount := 0
  else if aAmount > 1 then
    aAmount := 1;
  Result := sgcUIARGB(255, DoMix(16), DoMix(8), DoMix(0));
end;

{ TsgcTraderTape }

constructor TsgcTraderTape.Create(aCapacity: Integer);
begin
  inherited Create;
  if aCapacity < 1 then
    aCapacity := 1;
  SetLength(FRows, aCapacity);
  FLastKeys := TList<string>.Create;
  FFactor := CS_TRADER_TAPE_LARGE_FACTOR;
  FMinSamples := CS_TRADER_TAPE_LARGE_MIN_SAMPLES;
  Clear;
end;

destructor TsgcTraderTape.Destroy;
begin
  FLastKeys.Free;
  inherited;
end;

procedure TsgcTraderTape.Clear;
var
  i: Integer;
begin
  for i := 0 to High(FRows) do
    FRows[i] := Default (TsgcTraderTapeRow);
  FNext := 0;
  FCount := 0;
  FQtySum := 0;
  FLastTime := Low(Int64);
  FLastKeys.Clear;
end;

function TsgcTraderTape.GetCapacity: Integer;
begin
  Result := Length(FRows);
end;

function TsgcTraderTape.GetRow(aIndex: Integer): TsgcTraderTapeRow;
begin
  if (aIndex < 0) or (aIndex >= FCount) then
    Exit(Default (TsgcTraderTapeRow));
  Result := FRows[(FNext - 1 - aIndex + 2 * Length(FRows)) mod Length(FRows)];
end;

function TsgcTraderTape.AverageQty: Double;
begin
  if FCount = 0 then
    Result := 0
  else
    Result := FQtySum / FCount;
end;

procedure TsgcTraderTape.DoAdd(const aRow: TsgcTraderTapeRow);
begin
  // full: the slot of the next row holds the oldest one
  if FCount = Length(FRows) then
    FQtySum := FQtySum - FRows[FNext].Qty.ToDouble
  else
    Inc(FCount);
  FRows[FNext] := aRow;
  FQtySum := FQtySum + aRow.Qty.ToDouble;
  if FQtySum < 0 then
    FQtySum := 0;
  FNext := (FNext + 1) mod Length(FRows);
end;

function TsgcTraderTape.Merge(const aTrades: TArray<TsgcTraderTrade>): Integer;
var
  i: Integer;
  vRow: TsgcTraderTapeRow;
  vKey: string;
begin
  Result := 0;
  // oldest first, so the newest trade ends on top
  for i := High(aTrades) downto 0 do
  begin
    if aTrades[i].Time < FLastTime then
      Continue;
    vKey := sgcTraderTradeKey(aTrades[i]);
    if aTrades[i].Time = FLastTime then
    begin
      if FLastKeys.IndexOf(vKey) >= 0 then
        Continue;
    end
    else
    begin
      FLastTime := aTrades[i].Time;
      FLastKeys.Clear;
    end;
    FLastKeys.Add(vKey);
    vRow.Key := vKey;
    vRow.Time := aTrades[i].Time;
    vRow.Price := aTrades[i].Price;
    vRow.Qty := aTrades[i].Qty;
    vRow.Side := aTrades[i].Side;
    // against the average before the trade, so it does not raise its own bar
    vRow.Large := sgcTraderIsLargeTrade(vRow.Qty.ToDouble, AverageQty, FCount,
      FFactor, FMinSamples);
    DoAdd(vRow);
    Inc(Result);
  end;
end;

end.
