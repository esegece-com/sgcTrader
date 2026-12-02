{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_Account_Logic;

{$I sgcVer.inc}

interface

uses
  System.SysUtils, System.DateUtils, System.Math, System.Generics.Collections,
  // sgc
  sgcTrader_Decimal, sgcTrader_Types;

const
  { the layout of TsgcDashboardKPI.Render in DIPs: the padding around the
    card and the gap between the title and the value }
  CS_TRADER_ACCOUNT_CARD_PAD = 12;
  CS_TRADER_ACCOUNT_CARD_GAP = 2;
  { the one line KPI strip shown when the cards do not fit: its height and
    font size in DIPs and the separator between the values }
  CS_TRADER_ACCOUNT_KPI_LINE_HEIGHT = 22;
  CS_TRADER_ACCOUNT_KPI_LINE_FONT = 12;
  CS_TRADER_ACCOUNT_KPI_SEP = '  ' + #$00B7 + '  ';

type
  { the KPI cards, or one line of the same values }
  TsgcTraderAccountKPIView = (akvCards, akvLine);

  TsgcTraderAccountRowKind = (arkSame, arkAdded, arkChanged);

  { the result of TsgcTraderAccountRows.Apply: Kinds is aligned with the keys
    passed in (a repeated key is arkSame after its first occurrence), Removed
    the keys of the previous Apply that are gone }
  TsgcTraderAccountDiff = record
    Kinds: TArray<TsgcTraderAccountRowKind>;
    Removed: TArray<string>;
    Added: Integer;
    Changed: Integer;
    function IsEmpty: Boolean;
  end;

  { the rows of one grid by key; a signature is the displayed values of a row
    joined, so a row is changed when any displayed value changed }
  TsgcTraderAccountRows = class
  private
    FRows: TDictionary<string, string>;
  public
    constructor Create;
    destructor Destroy; override;
    function Apply(const aKeys, aSignatures: TArray<string>)
      : TsgcTraderAccountDiff;
    procedure Clear;
    function Count: Integer;
  end;

  { row keys: client order id (exchange order id when empty), trade id
    (order id plus time when empty), symbol, asset }
function sgcTraderAccountOrderKey(const aOrder: TsgcTraderOrder): string;
function sgcTraderAccountFillKey(const aFill: TsgcTraderFill): string;
function sgcTraderAccountPositionKey(const aPosition
  : TsgcTraderPosition): string;
function sgcTraderAccountBalanceKey(const aBalance: TsgcTraderBalance): string;

{ the market kind of a unified symbol, spot when it does not parse }
function sgcTraderAccountKindOf(const aSymbol: string): TsgcTraderMarketKind;
{ unrealized PnL in the quote asset of a linear perpetual position: signed
  aQty (long positive) * (aMark - aEntry) * aContractSize (0 = 1). False for
  spot, a flat position, or without entry or mark }
function sgcTraderAccountUPnL(aKind: TsgcTraderMarketKind;
  aQty, aEntry, aMark, aContractSize: Double; out aPnL: Double): Boolean;
{ uPnL in % of the position margin (entry notional / leverage, leverage below
  1 counts as 1), as the venues show it. False without a notional }
function sgcTraderAccountUPnLPct(aPnL, aQty, aEntry, aContractSize: Double;
  aLeverage: Integer; out aPct: Double): Boolean;
{ equity in aQuote: every balance (free + locked) valued at aPrices[i], the
  price of aBalances[i].Asset in aQuote (the quote asset itself counts 1, a
  price <= 0 is unknown and skipped), plus aUPnL }
function sgcTraderAccountEquity(const aBalances: TArray<TsgcTraderBalance>;
  const aPrices: TArray<Double>; const aQuote: string; aUPnL: Double): Double;
{ used margin in % of equity; False when equity <= 0 }
function sgcTraderAccountMarginRatio(aUsedMargin, aEquity: Double;
  out aRatio: Double): Boolean;
{ "hh:mm:ss" until aNextTime (UTC ms), "00:00:00" when due, '' without a
  time; more than a day shows "1d 02:03:04" }
function sgcTraderAccountFundingCountdown(aNextTime, aNowMs: Int64): string;
{ a funding rate fraction as a signed percent, 0.0001 = "+0.0100%" }
function sgcTraderAccountFundingRate(aRate: Double): string;
{ aValue with aDecimals and thousands separators, invariant ("1,234.50") }
function sgcTraderAccountFormatMoney(aValue: Double;
  aDecimals: Integer): string;
{ as sgcTraderAccountFormatMoney with a sign, "+12.30", "-0.50", "0.00" }
function sgcTraderAccountFormatPnL(aValue: Double; aDecimals: Integer): string;
{ a percent with a sign and 2 decimals, "+1.25%" }
function sgcTraderAccountFormatPct(aValue: Double): string;
{ the decimals of a step (0.01 = 2), aDefault for a zero step }
function sgcTraderAccountDecimals(const aStep: TsgcTraderDecimal;
  aDefault: Integer): Integer;
{ exact, with the decimals of aStep when it is not zero }
function sgcTraderAccountFormatDecimal(const aValue,
  aStep: TsgcTraderDecimal): string;
{ a float price with the decimals of aStep, '' for 0 }
function sgcTraderAccountFormatPrice(aValue: Double;
  const aStep: TsgcTraderDecimal): string;
{ the average fill price of an order with the decimals of aStep, '' when
  nothing is filled (a canceled limit order reports an average of 0) }
function sgcTraderAccountFormatAvgPrice(const aAvgPrice, aFilledQty,
  aStep: TsgcTraderDecimal): string;
{ "10x", '' for a leverage that is not known (0) }
function sgcTraderAccountLeverageText(aLeverage: Integer): string;
{ the height in device pixels of a KPI card that shows its title and its
  value: the layout of TsgcDashboardKPI.Render (CS_TRADER_ACCOUNT_CARD_PAD
  around, CS_TRADER_ACCOUNT_CARD_GAP between the lines) with the line
  heights aTitleLine and aValueLine in DIPs, at aScale, rounded up }
function sgcTraderAccountCardHeight(aTitleLine, aValueLine,
  aScale: Double): Integer;
{ local time of a UTC ms time, "hh:nn:ss" or "yyyy-mm-dd hh:nn:ss"; '' for 0 }
function sgcTraderAccountFormatTime(aTime: Int64; aWithDate: Boolean): string;
{ True for the fill of a liquidation: Binance names those orders
  "autoclose-..." (liquidation) and "adl_autoclose..." (auto deleverage) }
function sgcTraderAccountIsLiquidation(const aFill: TsgcTraderFill): Boolean;
{ "Open orders (3)", the bare caption for 0 }
function sgcTraderAccountTabCaption(const aCaption: string;
  aCount: Integer): string;
{ "Buy", "Sell"; "Long", "Short" for a position quantity }
{ True when the KPI cards row (aCardsHeight) leaves room for aMinRows grid
  rows of aRowHeight in a panel of aClientHeight, after the fixed parts
  (status strip, tab strip, orders bar and grid header: aFixedHeight) }
function sgcTraderAccountCardsFit(aClientHeight, aCardsHeight, aFixedHeight,
  aRowHeight, aMinRows: Integer): Boolean;
{ the KPI view of the account panel: the cards when they fit
  (sgcTraderAccountCardsFit), else the one line strip }
function sgcTraderAccountKPIView(aClientHeight, aCardsHeight, aFixedHeight,
  aRowHeight, aMinRows: Integer): TsgcTraderAccountKPIView;
{ the height in device pixels of the one line KPI strip at aScale }
function sgcTraderAccountKPILineHeight(aScale: Double): Integer;
{ the KPI cards in one line: "title value" for each pair of aTitles and
  aValues, joined by CS_TRADER_ACCOUNT_KPI_SEP; a pair without a value is
  left out }
function sgcTraderAccountKPILineText(const aTitles,
  aValues: array of string): string;
function sgcTraderAccountSideText(aSide: TsgcTraderSide): string;
function sgcTraderAccountPositionSide(const aQty: TsgcTraderDecimal): string;
function sgcTraderAccountStatusText(aStatus: TsgcTraderOrderStatus): string;
function sgcTraderAccountTypeText(aType: TsgcTraderOrderType): string;

implementation

var
  GInvariant: TFormatSettings;

  { TsgcTraderAccountDiff }

function TsgcTraderAccountDiff.IsEmpty: Boolean;
begin
  Result := (Added = 0) and (Changed = 0) and (Length(Removed) = 0);
end;

{ TsgcTraderAccountRows }

constructor TsgcTraderAccountRows.Create;
begin
  inherited Create;
  FRows := TDictionary<string, string>.Create;
end;

destructor TsgcTraderAccountRows.Destroy;
begin
  FRows.Free;
  inherited;
end;

function TsgcTraderAccountRows.Apply(const aKeys, aSignatures: TArray<string>)
  : TsgcTraderAccountDiff;
var
  i, vCount: Integer;
  vOld: string;
  oNew: TDictionary<string, string>;
  vKey: string;
begin
  Result := Default (TsgcTraderAccountDiff);
  SetLength(Result.Kinds, Length(aKeys));
  oNew := TDictionary<string, string>.Create;
  try
    for i := 0 to High(aKeys) do
    begin
      Result.Kinds[i] := arkSame;
      if oNew.ContainsKey(aKeys[i]) then
        Continue;
      oNew.Add(aKeys[i], aSignatures[i]);
      if not FRows.TryGetValue(aKeys[i], vOld) then
      begin
        Result.Kinds[i] := arkAdded;
        Inc(Result.Added);
      end
      else if vOld <> aSignatures[i] then
      begin
        Result.Kinds[i] := arkChanged;
        Inc(Result.Changed);
      end;
    end;
    vCount := 0;
    SetLength(Result.Removed, FRows.Count);
    for vKey in FRows.Keys do
      if not oNew.ContainsKey(vKey) then
      begin
        Result.Removed[vCount] := vKey;
        Inc(vCount);
      end;
    SetLength(Result.Removed, vCount);
    FRows.Clear;
    for vKey in oNew.Keys do
      FRows.Add(vKey, oNew[vKey]);
  finally
    oNew.Free;
  end;
end;

procedure TsgcTraderAccountRows.Clear;
begin
  FRows.Clear;
end;

function TsgcTraderAccountRows.Count: Integer;
begin
  Result := FRows.Count;
end;

{ keys }

function sgcTraderAccountOrderKey(const aOrder: TsgcTraderOrder): string;
begin
  Result := aOrder.ClientOrderId;
  if Result = '' then
    Result := 'x:' + aOrder.ExchangeOrderId;
end;

function sgcTraderAccountFillKey(const aFill: TsgcTraderFill): string;
begin
  Result := aFill.TradeId;
  if Result = '' then
    Result := 'x:' + aFill.ExchangeOrderId + ':' + IntToStr(aFill.Time);
end;

function sgcTraderAccountPositionKey(const aPosition
  : TsgcTraderPosition): string;
begin
  Result := aPosition.Symbol;
end;

function sgcTraderAccountBalanceKey(const aBalance: TsgcTraderBalance): string;
begin
  Result := UpperCase(aBalance.Asset);
end;

{ values }

function sgcTraderAccountKindOf(const aSymbol: string): TsgcTraderMarketKind;
var
  vSymbol: TsgcTraderSymbol;
begin
  if TsgcTraderSymbol.TryParse(aSymbol, vSymbol) then
    Result := vSymbol.Kind
  else
    Result := tmkSpot;
end;

function sgcTraderAccountUPnL(aKind: TsgcTraderMarketKind;
  aQty, aEntry, aMark, aContractSize: Double; out aPnL: Double): Boolean;
begin
  aPnL := 0;
  Result := (aKind = tmkLinearPerp) and (aQty <> 0) and (aEntry > 0) and
    (aMark > 0);
  if not Result then
    Exit;
  if aContractSize <= 0 then
    aContractSize := 1;
  aPnL := aQty * (aMark - aEntry) * aContractSize;
end;

function sgcTraderAccountUPnLPct(aPnL, aQty, aEntry, aContractSize: Double;
  aLeverage: Integer; out aPct: Double): Boolean;
var
  vMargin: Double;
begin
  aPct := 0;
  if aContractSize <= 0 then
    aContractSize := 1;
  if aLeverage < 1 then
    aLeverage := 1;
  vMargin := Abs(aQty) * aEntry * aContractSize / aLeverage;
  Result := vMargin > 0;
  if Result then
    aPct := aPnL / vMargin * 100;
end;

function sgcTraderAccountEquity(const aBalances: TArray<TsgcTraderBalance>;
  const aPrices: TArray<Double>; const aQuote: string; aUPnL: Double): Double;
var
  i: Integer;
  vTotal, vPrice: Double;
begin
  Result := aUPnL;
  for i := 0 to High(aBalances) do
  begin
    vTotal := aBalances[i].Free.ToDouble + aBalances[i].Locked.ToDouble;
    if SameText(aBalances[i].Asset, aQuote) then
      vPrice := 1
    else if i <= High(aPrices) then
      vPrice := aPrices[i]
    else
      vPrice := 0;
    if vPrice > 0 then
      Result := Result + vTotal * vPrice;
  end;
end;

function sgcTraderAccountMarginRatio(aUsedMargin, aEquity: Double;
  out aRatio: Double): Boolean;
begin
  aRatio := 0;
  Result := aEquity > 0;
  if Result then
    aRatio := aUsedMargin / aEquity * 100;
end;

function sgcTraderAccountFundingCountdown(aNextTime, aNowMs: Int64): string;
var
  vLeft, vDays, vHours, vMinutes, vSeconds: Int64;
begin
  if aNextTime <= 0 then
    Exit('');
  vLeft := (aNextTime - aNowMs) div 1000;
  if vLeft < 0 then
    vLeft := 0;
  vDays := vLeft div 86400;
  vHours := (vLeft mod 86400) div 3600;
  vMinutes := (vLeft mod 3600) div 60;
  vSeconds := vLeft mod 60;
  Result := Format('%.2d:%.2d:%.2d', [vHours, vMinutes, vSeconds]);
  if vDays > 0 then
    Result := IntToStr(vDays) + 'd ' + Result;
end;

function sgcTraderAccountFundingRate(aRate: Double): string;
begin
  Result := FormatFloat('0.0000', aRate * 100, GInvariant) + '%';
  if aRate > 0 then
    Result := '+' + Result;
end;

function DoMoneyMask(aDecimals: Integer): string;
begin
  if aDecimals <= 0 then
    Result := '#,##0'
  else
    Result := '#,##0.' + StringOfChar('0', aDecimals);
end;

function sgcTraderAccountFormatMoney(aValue: Double;
  aDecimals: Integer): string;
var
  vZero: string;
begin
  Result := FormatFloat(DoMoneyMask(aDecimals), aValue, GInvariant);
  // no "-0.00"
  vZero := FormatFloat(DoMoneyMask(aDecimals), 0, GInvariant);
  if Result = '-' + vZero then
    Result := vZero;
end;

function sgcTraderAccountFormatPnL(aValue: Double; aDecimals: Integer): string;
begin
  Result := sgcTraderAccountFormatMoney(aValue, aDecimals);
  if (aValue > 0) and (Result <> FormatFloat(DoMoneyMask(aDecimals), 0,
    GInvariant)) then
    Result := '+' + Result;
end;

function sgcTraderAccountFormatPct(aValue: Double): string;
begin
  Result := sgcTraderAccountFormatPnL(aValue, 2) + '%';
end;

function sgcTraderAccountDecimals(const aStep: TsgcTraderDecimal;
  aDefault: Integer): Integer;
begin
  if aStep.IsZero then
    Result := aDefault
  else
    Result := aStep.Scale;
end;

function sgcTraderAccountFormatDecimal(const aValue,
  aStep: TsgcTraderDecimal): string;
begin
  if aStep.IsZero then
    Result := aValue.ToString
  else
    Result := aValue.ToStringScale(aStep.Scale);
end;

function sgcTraderAccountFormatPrice(aValue: Double;
  const aStep: TsgcTraderDecimal): string;
var
  vDecimals: Integer;
begin
  if aValue = 0 then
    Exit('');
  vDecimals := sgcTraderAccountDecimals(aStep, 2);
  if vDecimals = 0 then
    Result := FormatFloat('0', aValue, GInvariant)
  else
    Result := FormatFloat('0.' + StringOfChar('0', vDecimals), aValue,
      GInvariant);
end;

function sgcTraderAccountFormatAvgPrice(const aAvgPrice, aFilledQty,
  aStep: TsgcTraderDecimal): string;
begin
  if aFilledQty.IsZero or aAvgPrice.IsZero then
    Result := ''
  else
    Result := sgcTraderAccountFormatDecimal(aAvgPrice, aStep);
end;

function sgcTraderAccountLeverageText(aLeverage: Integer): string;
begin
  if aLeverage <= 0 then
    Result := ''
  else
    Result := IntToStr(aLeverage) + 'x';
end;

function sgcTraderAccountCardHeight(aTitleLine, aValueLine,
  aScale: Double): Integer;
begin
  if aScale <= 0 then
    aScale := 1;
  // a small tolerance: 71.0000001 is 71 pixels, not 72
  Result := Ceil((2 * CS_TRADER_ACCOUNT_CARD_PAD + CS_TRADER_ACCOUNT_CARD_GAP +
    aTitleLine + aValueLine) * aScale - 0.001);
end;

function sgcTraderAccountFormatTime(aTime: Int64; aWithDate: Boolean): string;
var
  vTime: TDateTime;
begin
  if aTime <= 0 then
    Exit('');
  vTime := IncMilliSecond(UnixDateDelta, aTime);
  vTime := TTimeZone.Local.ToLocalTime(vTime);
  if aWithDate then
    Result := FormatDateTime('yyyy-mm-dd hh:nn:ss', vTime, GInvariant)
  else
    Result := FormatDateTime('hh:nn:ss', vTime, GInvariant);
end;

function sgcTraderAccountIsLiquidation(const aFill: TsgcTraderFill): Boolean;
var
  vId: string;
begin
  vId := LowerCase(aFill.ClientOrderId);
  Result := vId.StartsWith('autoclose-') or vId.StartsWith('adl_autoclose');
end;

function sgcTraderAccountTabCaption(const aCaption: string;
  aCount: Integer): string;
begin
  if aCount > 0 then
    Result := Format('%s (%d)', [aCaption, aCount])
  else
    Result := aCaption;
end;

function sgcTraderAccountCardsFit(aClientHeight, aCardsHeight, aFixedHeight,
  aRowHeight, aMinRows: Integer): Boolean;
begin
  Result := aClientHeight - aCardsHeight - aFixedHeight >= aRowHeight *
    aMinRows;
end;

function sgcTraderAccountKPIView(aClientHeight, aCardsHeight, aFixedHeight,
  aRowHeight, aMinRows: Integer): TsgcTraderAccountKPIView;
begin
  if sgcTraderAccountCardsFit(aClientHeight, aCardsHeight, aFixedHeight,
    aRowHeight, aMinRows) then
    Result := akvCards
  else
    Result := akvLine;
end;

function sgcTraderAccountKPILineHeight(aScale: Double): Integer;
begin
  if aScale <= 0 then
    aScale := 1;
  Result := Ceil(CS_TRADER_ACCOUNT_KPI_LINE_HEIGHT * aScale - 0.001);
end;

function sgcTraderAccountKPILineText(const aTitles,
  aValues: array of string): string;
var
  i: Integer;
begin
  Result := '';
  for i := 0 to Min(High(aTitles), High(aValues)) do
  begin
    if Trim(aValues[i]) = '' then
      Continue;
    if Result <> '' then
      Result := Result + CS_TRADER_ACCOUNT_KPI_SEP;
    Result := Result + aTitles[i] + ' ' + aValues[i];
  end;
end;

function sgcTraderAccountSideText(aSide: TsgcTraderSide): string;
begin
  if aSide = tsBuy then
    Result := 'Buy'
  else
    Result := 'Sell';
end;

function sgcTraderAccountPositionSide(const aQty: TsgcTraderDecimal): string;
begin
  case aQty.Sign of
    1:
      Result := 'Long';
    -1:
      Result := 'Short';
  else
    Result := 'Flat';
  end;
end;

function sgcTraderAccountStatusText(aStatus: TsgcTraderOrderStatus): string;
const
  CS_TEXT: array [TsgcTraderOrderStatus] of string = ('Pending', 'New',
    'Partially filled', 'Filled', 'Canceling', 'Canceled', 'Rejected',
    'Expired', 'Unknown');
begin
  Result := CS_TEXT[aStatus];
end;

function sgcTraderAccountTypeText(aType: TsgcTraderOrderType): string;
const
  CS_TEXT: array [TsgcTraderOrderType] of string = ('Market', 'Limit',
    'Stop market', 'Stop limit', 'Take profit market', 'Take profit limit');
begin
  Result := CS_TEXT[aType];
end;

initialization

GInvariant := TFormatSettings.Invariant;

end.
