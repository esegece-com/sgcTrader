{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Types;

{$I sgcVer.inc}

interface

uses
  System.SysUtils,
  // sgc
  sgcTrader_Decimal;

const
  { asset suffix of a futures margin balance kept apart from the spot
    balance of the same asset (KuCoin USDT:futures): Free is the available
    margin, Locked the equity minus the available margin }
  CS_SGCTRADER_FUTURES_BALANCE_SUFFIX = ':futures';

type
  TsgcTraderMarketKind = (tmkSpot, tmkLinearPerp);
  TsgcTraderSide = (tsBuy, tsSell);
  TsgcTraderOrderType = (totMarket, totLimit, totStopMarket, totStopLimit,
    totTakeProfitMarket, totTakeProfitLimit);
  TsgcTraderTimeInForce = (ttfGTC, ttfIOC, ttfFOK, ttfPostOnly);
  TsgcTraderOrderStatus = (tosPendingNew, tosNew, tosPartiallyFilled, tosFilled,
    tosPendingCancel, tosCanceled, tosRejected, tosExpired, tosUnknown);
  TsgcTraderMarginMode = (tmmCross, tmmIsolated);
  TsgcTraderInstrumentStatus = (tisTrading, tisHalted, tisDelisted);
  { the order types an instrument accepts (TsgcTraderInstrument.OrderKinds):
    the TsgcTraderOrderType values plus the post only limit (limit maker, a
    totLimit with ttfPostOnly) and the trailing stop, which have no
    TsgcTraderOrderType of their own }
  TsgcTraderOrderKind = (tokMarket, tokLimit, tokLimitMaker, tokStopMarket,
    tokStopLimit, tokTakeProfitMarket, tokTakeProfitLimit, tokTrailingStop);
  TsgcTraderOrderKinds = set of TsgcTraderOrderKind;

  { unified symbol, CCXT style: spot "BTC/USDT", linear perpetual
    "BTC/USDT:USDT" (settled in the quote asset). Assets are uppercase
    letters and digits. }
  TsgcTraderSymbol = record
  public
    Base: string;
    Quote: string;
    Settle: string;
    Kind: TsgcTraderMarketKind;
  public
    class function TryParse(const S: string; out aSymbol: TsgcTraderSymbol)
      : Boolean; static;
    function ToString: string;
  end;

  { all timestamps are Int64 milliseconds, UTC epoch }

  TsgcTraderInstrument = record
    BrokerId: string;
    Symbol: TsgcTraderSymbol;
    NativeSymbol: string;
    Kind: TsgcTraderMarketKind;
    PriceTick: TsgcTraderDecimal;
    LotStep: TsgcTraderDecimal;
    MinQty: TsgcTraderDecimal;
    MaxQty: TsgcTraderDecimal;
    MinNotional: TsgcTraderDecimal;
    ContractSize: TsgcTraderDecimal; // 1 for spot
    MakerFee: Double; // fraction, 0.001 = 0.1%; MakerFeeRate as a Double
    TakerFee: Double;
    MaxLeverage: Integer;
    Status: TsgcTraderInstrumentStatus;
    { exact fee fractions (0.001 = 0.1%), set with sgcTraderSetFees which
      keeps MakerFee and TakerFee in step; FeesDefault: the public default
      rates of the market, not the rates of the account }
    MakerFeeRate: TsgcTraderDecimal;
    TakerFeeRate: TsgcTraderDecimal;
    FeesDefault: Boolean;
    { empty: not reported, every type is passed to the broker }
    OrderKinds: TsgcTraderOrderKinds;
  end;

  TsgcTraderTicker = record
    Symbol: string;
    Last: Double;
    Bid: Double;
    Ask: Double;
    BidQty: Double;
    AskQty: Double;
    High24h: Double;
    Low24h: Double;
    Volume24h: Double;
    QuoteVolume24h: Double;
    Change24hPct: Double;
    Time: Int64;
  end;

  TsgcTraderTrade = record
    Symbol: string;
    TradeId: string;
    Price: TsgcTraderDecimal;
    Qty: TsgcTraderDecimal;
    Side: TsgcTraderSide; // aggressor
    Time: Int64;
  end;

  TsgcTraderBookLevel = record
    PriceTicks: Int64;
    QtyLots: Int64;
  end;

  TsgcTraderCandle = record
    OpenTime: Int64;
    Open: Double;
    High: Double;
    Low: Double;
    Close: Double;
    Volume: Double;
    Closed: Boolean;
  end;

  TsgcTraderFunding = record
    Symbol: string;
    Rate: Double;
    NextTime: Int64;
    MarkPrice: Double;
    IndexPrice: Double;
  end;

  TsgcTraderBalance = record
    Asset: string;
    Free: TsgcTraderDecimal;
    Locked: TsgcTraderDecimal;
  end;

  TsgcTraderPosition = record
    Symbol: string;
    Qty: TsgcTraderDecimal; // signed, long positive
    EntryPrice: TsgcTraderDecimal;
    MarkPrice: TsgcTraderDecimal;
    LiquidationPrice: TsgcTraderDecimal;
    UnrealizedPnL: Double;
    Margin: Double;
    Leverage: Integer;
    MarginMode: TsgcTraderMarginMode;
    UpdateTime: Int64;
  end;

  TsgcTraderOrder = record
    ClientOrderId: string;
    ExchangeOrderId: string;
    Symbol: string;
    Side: TsgcTraderSide;
    OrderType: TsgcTraderOrderType;
    TimeInForce: TsgcTraderTimeInForce;
    Price: TsgcTraderDecimal;
    StopPrice: TsgcTraderDecimal;
    Qty: TsgcTraderDecimal;
    FilledQty: TsgcTraderDecimal;
    AvgFillPrice: TsgcTraderDecimal;
    ReduceOnly: Boolean;
    Status: TsgcTraderOrderStatus;
    CreateTime: Int64;
    UpdateTime: Int64;
    RejectReason: string;
  end;

  TsgcTraderFill = record
    TradeId: string;
    ExchangeOrderId: string;
    ClientOrderId: string;
    Symbol: string;
    Side: TsgcTraderSide;
    Price: TsgcTraderDecimal;
    Qty: TsgcTraderDecimal;
    Fee: TsgcTraderDecimal;
    FeeAsset: string;
    IsMaker: Boolean;
    Time: Int64;
  end;

  { short lowercase names for logs and settings ("buy", "stop_limit",
    "partially_filled", ...); parsing ignores case }
function sgcTraderEnumToStr(aValue: TsgcTraderMarketKind): string; overload;
function sgcTraderEnumToStr(aValue: TsgcTraderSide): string; overload;
function sgcTraderEnumToStr(aValue: TsgcTraderOrderType): string; overload;
function sgcTraderEnumToStr(aValue: TsgcTraderTimeInForce): string; overload;
function sgcTraderEnumToStr(aValue: TsgcTraderOrderStatus): string; overload;
function sgcTraderEnumToStr(aValue: TsgcTraderMarginMode): string; overload;
function sgcTraderEnumToStr(aValue: TsgcTraderInstrumentStatus)
  : string; overload;

function sgcTraderTryStrToEnum(const S: string;
  out aValue: TsgcTraderMarketKind): Boolean; overload;
function sgcTraderTryStrToEnum(const S: string; out aValue: TsgcTraderSide)
  : Boolean; overload;
function sgcTraderTryStrToEnum(const S: string; out aValue: TsgcTraderOrderType)
  : Boolean; overload;
function sgcTraderTryStrToEnum(const S: string;
  out aValue: TsgcTraderTimeInForce): Boolean; overload;
function sgcTraderTryStrToEnum(const S: string;
  out aValue: TsgcTraderOrderStatus): Boolean; overload;
function sgcTraderTryStrToEnum(const S: string;
  out aValue: TsgcTraderMarginMode): Boolean; overload;
function sgcTraderTryStrToEnum(const S: string;
  out aValue: TsgcTraderInstrumentStatus): Boolean; overload;

{ True for filled, canceled, rejected and expired }
function sgcTraderIsFinal(aStatus: TsgcTraderOrderStatus): Boolean;

{ "market", "limit", "limit_maker", ..., "trailing_stop" }
function sgcTraderOrderKindName(aKind: TsgcTraderOrderKind): string;
{ the kind of an order: a totLimit with ttfPostOnly is tokLimitMaker }
function sgcTraderOrderKindOf(const aOrder: TsgcTraderOrder)
  : TsgcTraderOrderKind;
{ sets the exact rates and the Double copies of an instrument }
procedure sgcTraderSetFees(var aInstrument: TsgcTraderInstrument;
  const aMaker, aTaker: TsgcTraderDecimal; aDefault: Boolean);

implementation

const
  CS_MARKET_KIND: array [TsgcTraderMarketKind] of string = ('spot', 'linear');
  CS_SIDE: array [TsgcTraderSide] of string = ('buy', 'sell');
  CS_ORDER_TYPE: array [TsgcTraderOrderType] of string = ('market', 'limit',
    'stop_market', 'stop_limit', 'take_profit_market', 'take_profit_limit');
  CS_TIME_IN_FORCE: array [TsgcTraderTimeInForce] of string = ('gtc', 'ioc',
    'fok', 'post_only');
  CS_ORDER_STATUS: array [TsgcTraderOrderStatus] of string = ('pending_new',
    'new', 'partially_filled', 'filled', 'pending_cancel', 'canceled',
    'rejected', 'expired', 'unknown');
  CS_MARGIN_MODE: array [TsgcTraderMarginMode] of string = ('cross',
    'isolated');
  CS_INSTRUMENT_STATUS: array [TsgcTraderInstrumentStatus] of string =
    ('trading', 'halted', 'delisted');

function DoFindName(const S: string; const aNames: array of string): Integer;
var
  i: Integer;
begin
  for i := Low(aNames) to High(aNames) do
    if SameText(S, aNames[i]) then
      Exit(i);
  Result := -1;
end;

function DoIsAsset(const S: string): Boolean;
var
  i: Integer;
begin
  Result := S <> '';
  for i := 1 to Length(S) do
    if not CharInSet(S[i], ['A' .. 'Z', 'a' .. 'z', '0' .. '9']) then
      Exit(False);
end;

class function TsgcTraderSymbol.TryParse(const S: string;
  out aSymbol: TsgcTraderSymbol): Boolean;
var
  vSlash, vColon: Integer;
  vBase, vQuote, vSettle: string;
begin
  aSymbol := Default (TsgcTraderSymbol);
  Result := False;
  vSlash := Pos('/', S);
  if vSlash = 0 then
    Exit;
  vColon := Pos(':', S);
  vBase := Copy(S, 1, vSlash - 1);
  vSettle := '';
  if vColon = 0 then
    vQuote := Copy(S, vSlash + 1, MaxInt)
  else
  begin
    if vColon < vSlash then
      Exit;
    vQuote := Copy(S, vSlash + 1, vColon - vSlash - 1);
    vSettle := Copy(S, vColon + 1, MaxInt);
    if not DoIsAsset(vSettle) then
      Exit;
  end;
  if not(DoIsAsset(vBase) and DoIsAsset(vQuote)) then
    Exit;
  vBase := UpperCase(vBase);
  vQuote := UpperCase(vQuote);
  vSettle := UpperCase(vSettle);
  // only linear perpetuals (settled in the quote asset) are supported
  if (vSettle <> '') and (vSettle <> vQuote) then
    Exit;
  aSymbol.Base := vBase;
  aSymbol.Quote := vQuote;
  aSymbol.Settle := vSettle;
  if vSettle = '' then
    aSymbol.Kind := tmkSpot
  else
    aSymbol.Kind := tmkLinearPerp;
  Result := True;
end;

function TsgcTraderSymbol.ToString: string;
begin
  Result := Base + '/' + Quote;
  if Kind = tmkLinearPerp then
  begin
    if Settle <> '' then
      Result := Result + ':' + Settle
    else
      Result := Result + ':' + Quote;
  end;
end;

function sgcTraderEnumToStr(aValue: TsgcTraderMarketKind): string;
begin
  Result := CS_MARKET_KIND[aValue];
end;

function sgcTraderEnumToStr(aValue: TsgcTraderSide): string;
begin
  Result := CS_SIDE[aValue];
end;

function sgcTraderEnumToStr(aValue: TsgcTraderOrderType): string;
begin
  Result := CS_ORDER_TYPE[aValue];
end;

function sgcTraderEnumToStr(aValue: TsgcTraderTimeInForce): string;
begin
  Result := CS_TIME_IN_FORCE[aValue];
end;

function sgcTraderEnumToStr(aValue: TsgcTraderOrderStatus): string;
begin
  Result := CS_ORDER_STATUS[aValue];
end;

function sgcTraderEnumToStr(aValue: TsgcTraderMarginMode): string;
begin
  Result := CS_MARGIN_MODE[aValue];
end;

function sgcTraderEnumToStr(aValue: TsgcTraderInstrumentStatus): string;
begin
  Result := CS_INSTRUMENT_STATUS[aValue];
end;

function sgcTraderTryStrToEnum(const S: string;
  out aValue: TsgcTraderMarketKind): Boolean;
var
  i: Integer;
begin
  i := DoFindName(S, CS_MARKET_KIND);
  Result := i >= 0;
  if Result then
    aValue := TsgcTraderMarketKind(i)
  else
    aValue := Low(TsgcTraderMarketKind);
end;

function sgcTraderTryStrToEnum(const S: string;
  out aValue: TsgcTraderSide): Boolean;
var
  i: Integer;
begin
  i := DoFindName(S, CS_SIDE);
  Result := i >= 0;
  if Result then
    aValue := TsgcTraderSide(i)
  else
    aValue := Low(TsgcTraderSide);
end;

function sgcTraderTryStrToEnum(const S: string;
  out aValue: TsgcTraderOrderType): Boolean;
var
  i: Integer;
begin
  i := DoFindName(S, CS_ORDER_TYPE);
  Result := i >= 0;
  if Result then
    aValue := TsgcTraderOrderType(i)
  else
    aValue := Low(TsgcTraderOrderType);
end;

function sgcTraderTryStrToEnum(const S: string;
  out aValue: TsgcTraderTimeInForce): Boolean;
var
  i: Integer;
begin
  i := DoFindName(S, CS_TIME_IN_FORCE);
  Result := i >= 0;
  if Result then
    aValue := TsgcTraderTimeInForce(i)
  else
    aValue := Low(TsgcTraderTimeInForce);
end;

function sgcTraderTryStrToEnum(const S: string;
  out aValue: TsgcTraderOrderStatus): Boolean;
var
  i: Integer;
begin
  i := DoFindName(S, CS_ORDER_STATUS);
  Result := i >= 0;
  if Result then
    aValue := TsgcTraderOrderStatus(i)
  else
    aValue := Low(TsgcTraderOrderStatus);
end;

function sgcTraderTryStrToEnum(const S: string;
  out aValue: TsgcTraderMarginMode): Boolean;
var
  i: Integer;
begin
  i := DoFindName(S, CS_MARGIN_MODE);
  Result := i >= 0;
  if Result then
    aValue := TsgcTraderMarginMode(i)
  else
    aValue := Low(TsgcTraderMarginMode);
end;

function sgcTraderTryStrToEnum(const S: string;
  out aValue: TsgcTraderInstrumentStatus): Boolean;
var
  i: Integer;
begin
  i := DoFindName(S, CS_INSTRUMENT_STATUS);
  Result := i >= 0;
  if Result then
    aValue := TsgcTraderInstrumentStatus(i)
  else
    aValue := Low(TsgcTraderInstrumentStatus);
end;

function sgcTraderIsFinal(aStatus: TsgcTraderOrderStatus): Boolean;
begin
  Result := aStatus in [tosFilled, tosCanceled, tosRejected, tosExpired];
end;

function sgcTraderOrderKindName(aKind: TsgcTraderOrderKind): string;
const
  CS_ORDER_KIND: array [TsgcTraderOrderKind] of string = ('market', 'limit',
    'limit_maker', 'stop_market', 'stop_limit', 'take_profit_market',
    'take_profit_limit', 'trailing_stop');
begin
  Result := CS_ORDER_KIND[aKind];
end;

function sgcTraderOrderKindOf(const aOrder: TsgcTraderOrder)
  : TsgcTraderOrderKind;
begin
  case aOrder.OrderType of
    totLimit:
      if aOrder.TimeInForce = ttfPostOnly then
        Result := tokLimitMaker
      else
        Result := tokLimit;
    totStopMarket:
      Result := tokStopMarket;
    totStopLimit:
      Result := tokStopLimit;
    totTakeProfitMarket:
      Result := tokTakeProfitMarket;
    totTakeProfitLimit:
      Result := tokTakeProfitLimit;
  else
    Result := tokMarket;
  end;
end;

procedure sgcTraderSetFees(var aInstrument: TsgcTraderInstrument;
  const aMaker, aTaker: TsgcTraderDecimal; aDefault: Boolean);
begin
  aInstrument.MakerFeeRate := aMaker;
  aInstrument.TakerFeeRate := aTaker;
  aInstrument.MakerFee := aMaker.ToDouble;
  aInstrument.TakerFee := aTaker.ToDouble;
  aInstrument.FeesDefault := aDefault;
end;

end.
