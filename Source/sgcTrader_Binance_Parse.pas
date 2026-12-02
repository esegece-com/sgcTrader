{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Binance_Parse;

{$I sgcVer.inc}
{ Binance Spot parse layer: pure functions (no I/O, no broker state) that turn
  Binance Spot payloads into the unified records of sgcTrader_Types.

  Venue common helpers (also for the Binance USD-M sibling unit)
  - sgcTraderBinanceToOrderStatus, sgcTraderBinanceToExecType,
  sgcTraderBinanceToTimeInForce, sgcTraderBinanceToSide: map a venue name
  to the unified value. An unknown name gives a safe default (tosUnknown,
  bxtUnknown, ttfGTC, tsBuy) and False, never an exception. Each one takes
  a scanner range (hot path, no allocation) or a string.
  - sgcTraderBinanceErrorReason, sgcTraderBinanceParseError: the error body
  with "code" and "msg" of REST and of the market streams, and the "error"
  object of the WebSocket API, with the code kept and mapped to a reason.
  - sgcTraderBinanceParseFilters: PRICE_FILTER, LOT_SIZE, MARKET_LOT_SIZE,
  NOTIONAL and MIN_NOTIONAL ("minNotional", or "notional" as USD-M sends).
  - TsgcTraderBinanceMarket: the per instrument grids of the hot path; Init
  it once per instrument, not per message.

  REST (cold path, System.JSON, raise EsgcTraderBinance on a malformed body,
  an unknown symbol or a price or size off the instrument grid)
  - exchangeInfo, depth, klines, ticker/24hr, account, order (POST, DELETE,
  GET), openOrders, myTrades.

  WebSocket (hot path, sgcTrader_JSONScan, return False on malformed or off
  grid input, never raise)
  - sgcTraderBinanceRoute: event kind, symbol and times of any message, so
  the engine picks the instrument before the full parse. Accepts the raw
  event, the combined stream form ("stream" plus a "data" object) and the
  WebSocket API user data form ("subscriptionId" plus an "event" object),
  the same as every parser below.
  - depthUpdate, trade and aggTrade, kline, 24hrTicker and bookTicker do not
  allocate (the depth level arrays grow only when a message has more levels
  than their capacity). executionReport, outboundAccountPosition and
  balanceUpdate allocate their strings.
  - serverShutdown and eventStreamTerminated carry no payload beyond the
  times that sgcTraderBinanceRoute returns.

  Prices and sizes are exact: they must be multiples of the instrument tick
  and lot step, an off grid value is an error and is never rounded. Doubles
  are only used for candles, tickers and the derived average fill price. }

interface

uses
  System.SysUtils, System.Generics.Collections, System.JSON,
  // sgc
  sgcTrader_Decimal, sgcTrader_Types, sgcTrader_Instruments, sgcTrader_Candles,
  sgcTrader_JSONScan;

const
  CS_SGCTRADER_BINANCE_SYMBOL_MAX = 24;

type
  EsgcTraderBinance = class(Exception);

  TsgcTraderBinanceErrorReason = (berOther, berRateLimit, berTimestamp,
    berOrderRejected, berUnknownOrder, berFilterFailure);

  TsgcTraderBinanceError = record
    code: Integer;
    Msg: string;
    reason: TsgcTraderBinanceErrorReason;
  end;

  TsgcTraderBinanceExecType = (bxtNew, bxtTrade, bxtCanceled, bxtRejected,
    bxtExpired, bxtAmendment, bxtTradePrevention, bxtUnknown);

  { the fields of a message whose venue value had no unified mapping }
  TsgcTraderBinanceUnknown = (bukStatus, bukExecType, bukOrderType,
    bukTimeInForce);
  TsgcTraderBinanceUnknownSet = set of TsgcTraderBinanceUnknown;

  TsgcTraderBinanceEvent = (bevUnknown, bevDepthUpdate, bevTrade, bevAggTrade,
    bevKline, bevTicker24h, bevBookTicker, bevExecutionReport,
    bevAccountPosition, bevBalanceUpdate, bevStreamTerminated,
    bevServerShutdown, bevResponse, bevError);

  { zero when the filter or the field is absent }
  TsgcTraderBinanceFilters = record
    PriceTick: TsgcTraderDecimal;
    MinPrice: TsgcTraderDecimal;
    MaxPrice: TsgcTraderDecimal;
    LotStep: TsgcTraderDecimal;
    MinQty: TsgcTraderDecimal;
    MaxQty: TsgcTraderDecimal;
    MarketLotStep: TsgcTraderDecimal;
    MarketMinQty: TsgcTraderDecimal;
    MarketMaxQty: TsgcTraderDecimal;
    minNotional: TsgcTraderDecimal;
    MaxNotional: TsgcTraderDecimal;
  end;

  TsgcTraderBinanceSymbolInfo = record
    instrument: TsgcTraderInstrument;
    Filters: TsgcTraderBinanceFilters;
    NativeStatus: string;
  end;

  TsgcTraderBinanceMarket = record
    NativeSymbol: string;
    symbol: string;
    PriceTick: TsgcTraderDecimal;
    LotStep: TsgcTraderDecimal;
    price: TsgcTraderJSONScanGrid;
    Qty: TsgcTraderJSONScanGrid;
    { False when the instrument has no native symbol or no valid grid }
    function Init(const aInstrument: TsgcTraderInstrument): Boolean;
  end;

  TsgcTraderBinanceRoute = record
    event: TsgcTraderBinanceEvent;
    EventTime: Int64;
    { "T": trade or transaction time, the shutdown time of serverShutdown }
    Time: Int64;
    SymbolLen: Integer;
    SymbolChars: array [0 .. CS_SGCTRADER_BINANCE_SYMBOL_MAX - 1] of Char;
    function SymbolIs(const aNativeSymbol: string): Boolean;
    function symbol: string;
  end;

  { U and u feed the book sequence policy: an update continues the book when
    U <= last u + 1 <= u }
  TsgcTraderBinanceDepthUpdate = record
    EventTime: Int64;
    FirstUpdateId: Int64;
    FinalUpdateId: Int64;
    Bids: TArray<TsgcTraderBookLevel>;
    Asks: TArray<TsgcTraderBookLevel>;
    BidCount: Integer;
    AskCount: Integer;
    procedure Init(aCapacity: Integer);
  end;

  TsgcTraderBinanceTrade = record
    Aggregate: Boolean;
    EventTime: Int64;
    TradeTime: Int64;
    TradeId: Int64;
    FirstTradeId: Int64;
    LastTradeId: Int64;
    PriceTicks: Int64;
    QtyLots: Int64;
    BuyerIsMaker: Boolean;
  end;

  TsgcTraderBinanceKline = record
    Interval: TsgcTraderInterval;
    EventTime: Int64;
    CloseTime: Int64;
    Candle: TsgcTraderCandle;
  end;

  TsgcTraderBinanceBookTicker = record
    UpdateId: Int64;
    BidTicks: Int64;
    BidLots: Int64;
    AskTicks: Int64;
    AskLots: Int64;
  end;

  { Order.ClientOrderId is the id of the order the report is about ("C" on a
    cancel, else "c"); RequestClientOrderId is "c" as sent. Fill holds l, L,
    n, N and m of every report, HasFill is True for x = TRADE only. }
  TsgcTraderBinanceExecution = record
    EventTime: Int64;
    TransactTime: Int64;
    ExecType: TsgcTraderBinanceExecType;
    order: TsgcTraderOrder;
    RequestClientOrderId: string;
    OrigClientOrderId: string;
    HasFill: Boolean;
    fill: TsgcTraderFill;
    unknown: TsgcTraderBinanceUnknownSet;
  end;

  { outboundAccountPosition lists the changed assets, zeros included }
  TsgcTraderBinanceAccountPosition = record
    EventTime: Int64;
    UpdateTime: Int64;
    Balances: TArray<TsgcTraderBalance>;
  end;

  TsgcTraderBinanceBalanceDelta = record
    EventTime: Int64;
    ClearTime: Int64;
    Asset: string;
    Delta: TsgcTraderDecimal;
  end;

  { venue common maps }
function sgcTraderBinanceToOrderStatus(const aText: TsgcTraderJSONScanRange;
  out aStatus: TsgcTraderOrderStatus): Boolean; overload;
function sgcTraderBinanceToOrderStatus(const S: string;
  out aStatus: TsgcTraderOrderStatus): Boolean; overload;
function sgcTraderBinanceToExecType(const aText: TsgcTraderJSONScanRange;
  out aExecType: TsgcTraderBinanceExecType): Boolean; overload;
function sgcTraderBinanceToExecType(const S: string;
  out aExecType: TsgcTraderBinanceExecType): Boolean; overload;
function sgcTraderBinanceToTimeInForce(const aText: TsgcTraderJSONScanRange;
  out aTimeInForce: TsgcTraderTimeInForce): Boolean; overload;
function sgcTraderBinanceToTimeInForce(const S: string;
  out aTimeInForce: TsgcTraderTimeInForce): Boolean; overload;
function sgcTraderBinanceToSide(const aText: TsgcTraderJSONScanRange;
  out aSide: TsgcTraderSide): Boolean; overload;
function sgcTraderBinanceToSide(const S: string; out aSide: TsgcTraderSide)
  : Boolean; overload;
{ spot order types; LIMIT_MAKER is a limit order with aPostOnly True; an
  unknown type gives totLimit and False }
function sgcTraderBinanceSpotToOrderType(const aText: TsgcTraderJSONScanRange;
  out aType: TsgcTraderOrderType; out aPostOnly: Boolean): Boolean; overload;
function sgcTraderBinanceSpotToOrderType(const S: string;
  out aType: TsgcTraderOrderType; out aPostOnly: Boolean): Boolean; overload;
function sgcTraderBinanceErrorReason(aCode: Integer)
  : TsgcTraderBinanceErrorReason;
{ False when aBody is not an error body }
function sgcTraderBinanceParseError(const aBody: string;
  out aError: TsgcTraderBinanceError): Boolean;
function sgcTraderBinanceParseFilters(const aFilters: TJSONArray)
  : TsgcTraderBinanceFilters;

{ REST }
{ every symbol; Status is tisTrading only for TRADING, and a symbol without a
  valid tick or lot step is listed as tisHalted }
function sgcTraderBinanceParseExchangeInfo(const aBody, aBrokerId: string)
  : TArray<TsgcTraderBinanceSymbolInfo>;

const
  { the public default fees of Binance Spot (regular user, no BNB discount),
    replaced by the account rates when the broker has keys }
  CS_SGCTRADER_BINANCE_MAKER_FEE = '0.001';
  CS_SGCTRADER_BINANCE_TAKER_FEE = '0.001';

  { symbols[].orderTypes as order kinds; aFutures: the USD-M names (STOP and
    TAKE_PROFIT are limit orders there) and the post only limit from GTX in
    symbols[].timeInForce. Empty when the symbol has no orderTypes: the broker
    default applies (TsgcTraderBroker.SupportedOrderKinds) }
function sgcTraderBinanceParseOrderKinds(aSymbol: TJSONObject;
  aFutures: Boolean): TsgcTraderOrderKinds;
{ GET /api/v3/account/commission: standard plus tax plus special commission,
  maker and taker; False when the answer is not for aNativeSymbol }
function sgcTraderBinanceParseCommission(const aBody, aNativeSymbol: string;
  out aMaker, aTaker: TsgcTraderDecimal): Boolean;
procedure sgcTraderBinanceParseDepth(const aBody: string;
  const aMarket: TsgcTraderBinanceMarket; out aLastUpdateId: Int64;
  out aBids, aAsks: TArray<TsgcTraderBookLevel>);
{ a candle is closed when its close time is before aNowMs }
function sgcTraderBinanceParseKlines(const aBody: string; aNowMs: Int64)
  : TArray<TsgcTraderCandle>;
function sgcTraderBinanceParseTicker24h(const aBody: string;
  const aMarket: TsgcTraderBinanceMarket): TsgcTraderTicker;
{ balances with free and locked both zero are skipped }
function sgcTraderBinanceParseAccount(const aBody: string)
  : TArray<TsgcTraderBalance>;
{ the answer of POST, DELETE and GET /api/v3/order; aFills are the "fills"
  of a FULL answer; unmapped values are added to aUnknown }
function sgcTraderBinanceParseOrder(const aBody, aBrokerId: string;
  aInstruments: TsgcTraderInstruments; out aFills: TArray<TsgcTraderFill>;
  var aUnknown: TsgcTraderBinanceUnknownSet): TsgcTraderOrder;
function sgcTraderBinanceParseOpenOrders(const aBody, aBrokerId: string;
  aInstruments: TsgcTraderInstruments;
  var aUnknown: TsgcTraderBinanceUnknownSet): TArray<TsgcTraderOrder>;
function sgcTraderBinanceParseMyTrades(const aBody, aBrokerId: string;
  aInstruments: TsgcTraderInstruments): TArray<TsgcTraderFill>;

{ WebSocket }
{ False only for malformed JSON; an unknown event gives bevUnknown }
function sgcTraderBinanceRoute(const aText: string;
  out aRoute: TsgcTraderBinanceRoute): Boolean;
function sgcTraderBinanceParseDepthUpdate(const aText: string;
  const aMarket: TsgcTraderBinanceMarket;
  var aUpdate: TsgcTraderBinanceDepthUpdate): Boolean;
function sgcTraderBinanceParseTrade(const aText: string;
  const aMarket: TsgcTraderBinanceMarket;
  out aTrade: TsgcTraderBinanceTrade): Boolean;
function sgcTraderBinanceToTrade(const aMarket: TsgcTraderBinanceMarket;
  const aTrade: TsgcTraderBinanceTrade): TsgcTraderTrade;
function sgcTraderBinanceParseKline(const aText: string;
  const aMarket: TsgcTraderBinanceMarket;
  out aKline: TsgcTraderBinanceKline): Boolean;
function sgcTraderBinanceParseTicker(const aText: string;
  const aMarket: TsgcTraderBinanceMarket;
  var aTicker: TsgcTraderTicker): Boolean;
function sgcTraderBinanceParseBookTicker(const aText: string;
  const aMarket: TsgcTraderBinanceMarket;
  out aBook: TsgcTraderBinanceBookTicker): Boolean;
function sgcTraderBinanceParseExecutionReport(const aText: string;
  const aMarket: TsgcTraderBinanceMarket;
  out aReport: TsgcTraderBinanceExecution): Boolean;
function sgcTraderBinanceParseAccountPosition(const aText: string;
  out aPosition: TsgcTraderBinanceAccountPosition): Boolean;
function sgcTraderBinanceParseBalanceUpdate(const aText: string;
  out aDelta: TsgcTraderBinanceBalanceDelta): Boolean;

implementation

type
  PsgcTraderBinanceMarket = ^TsgcTraderBinanceMarket;
  PsgcTraderBinanceDepthUpdate = ^TsgcTraderBinanceDepthUpdate;
  PsgcTraderBinanceTrade = ^TsgcTraderBinanceTrade;
  PsgcTraderBinanceKline = ^TsgcTraderBinanceKline;
  PsgcTraderTicker = ^TsgcTraderTicker;
  PsgcTraderBinanceBookTicker = ^TsgcTraderBinanceBookTicker;
  PsgcTraderBinanceExecution = ^TsgcTraderBinanceExecution;
  PsgcTraderBinanceAccountPosition = ^TsgcTraderBinanceAccountPosition;
  PsgcTraderBinanceBalanceDelta = ^TsgcTraderBinanceBalanceDelta;

  { handler of one single character member; it must consume the value }
  TsgcBinanceField = function(var aScan: TsgcTraderJSONScan; aKey: Char;
    aContext: Pointer): Boolean;

  TsgcBinanceContext = record
    market: PsgcTraderBinanceMarket;
    Seen: Cardinal;
    Target: Pointer;
    PostOnly: Boolean;
    OrderId: Int64;
    TradeId: Int64;
    Quote: TsgcTraderDecimal;
  end;

  PsgcBinanceContext = ^TsgcBinanceContext;

  TsgcBinanceBalanceContext = record
    Seen: Cardinal;
    Balance: TsgcTraderBalance;
  end;

  PsgcBinanceBalanceContext = ^TsgcBinanceBalanceContext;

const
  CS_BINANCE_STATUS: array [0 .. 8] of string = ('NEW', 'PARTIALLY_FILLED',
    'FILLED', 'CANCELED', 'PENDING_CANCEL', 'REJECTED', 'EXPIRED',
    'EXPIRED_IN_MATCH', 'PENDING_NEW');
  CS_BINANCE_STATUS_MAP: array [0 .. 8] of TsgcTraderOrderStatus = (tosNew,
    tosPartiallyFilled, tosFilled, tosCanceled, tosPendingCancel, tosRejected,
    tosExpired, tosExpired, tosPendingNew);
  CS_BINANCE_EXEC_TYPE: array [bxtNew .. bxtTradePrevention] of string = ('NEW',
    'TRADE', 'CANCELED', 'REJECTED', 'EXPIRED', 'AMENDMENT',
    'TRADE_PREVENTION');
  CS_BINANCE_TIF: array [0 .. 3] of string = ('GTC', 'IOC', 'FOK', 'GTX');
  CS_BINANCE_TIF_MAP: array [0 .. 3] of TsgcTraderTimeInForce = (ttfGTC, ttfIOC,
    ttfFOK, ttfPostOnly);
  CS_BINANCE_SIDE: array [TsgcTraderSide] of string = ('BUY', 'SELL');
  CS_BINANCE_SPOT_TYPE: array [0 .. 6] of string = ('MARKET', 'LIMIT',
    'LIMIT_MAKER', 'STOP_LOSS', 'STOP_LOSS_LIMIT', 'TAKE_PROFIT',
    'TAKE_PROFIT_LIMIT');
  CS_BINANCE_SPOT_TYPE_MAP: array [0 .. 6] of TsgcTraderOrderType = (totMarket,
    totLimit, totLimit, totStopMarket, totStopLimit, totTakeProfitMarket,
    totTakeProfitLimit);
  CS_BINANCE_EVENT: array [TsgcTraderBinanceEvent] of string = ('',
    'depthUpdate', 'trade', 'aggTrade', 'kline', '24hrTicker', 'bookTicker',
    'executionReport', 'outboundAccountPosition', 'balanceUpdate',
    'eventStreamTerminated', 'serverShutdown', '', '');
  CS_BINANCE_INTERVAL: array [TsgcTraderInterval] of string = ('1s', '1m', '3m',
    '5m', '15m', '30m', '1h', '2h', '4h', '6h', '12h', '1d', '1w', '1M');

  { ------------------------------------------------------------------------
    shared helpers
    ------------------------------------------------------------------------ }

function DoRange(const S: string): TsgcTraderJSONScanRange;
begin
  Result.Text := PChar(S);
  Result.Len := Length(S);
  Result.Escaped := False;
end;

function DoIndexOf(const aText: TsgcTraderJSONScanRange;
  const aNames: array of string): Integer;
var
  i: Integer;
begin
  for i := Low(aNames) to High(aNames) do
    if aText.Match(aNames[i]) then
      Exit(i);
  Result := -1;
end;

function DoMark(var aSeen: Cardinal; aBit: Cardinal): Boolean; inline;
begin
  // ... a known member that appears twice makes the message ambiguous
  Result := (aSeen and aBit) = 0;
  aSeen := aSeen or aBit;
end;

function DoHas(aSeen, aMask: Cardinal): Boolean; inline;
begin
  Result := (aSeen and aMask) = aMask;
end;

function DoAvgPrice(const aQuote, aQty, aTick: TsgcTraderDecimal)
  : TsgcTraderDecimal;
begin
  // ... derived value (cumulative quote / cumulative qty) on the price tick
  if (aQuote.Sign <= 0) or (aQty.Sign <= 0) or (aTick.Sign <= 0) then
    Result := TsgcTraderDecimal.Zero
  else
    Result := TsgcTraderDecimal.FromTicks
      (Round(aQuote.ToDouble / aQty.ToDouble / aTick.ToDouble), aTick);
end;

{ ------------------------------------------------------------------------
  venue common maps
  ------------------------------------------------------------------------ }

function sgcTraderBinanceToOrderStatus(const aText: TsgcTraderJSONScanRange;
  out aStatus: TsgcTraderOrderStatus): Boolean;
var
  vIndex: Integer;
begin
  vIndex := DoIndexOf(aText, CS_BINANCE_STATUS);
  Result := vIndex >= 0;
  if Result then
    aStatus := CS_BINANCE_STATUS_MAP[vIndex]
  else
    aStatus := tosUnknown;
end;

function sgcTraderBinanceToOrderStatus(const S: string;
  out aStatus: TsgcTraderOrderStatus): Boolean;
begin
  Result := sgcTraderBinanceToOrderStatus(DoRange(S), aStatus);
end;

function sgcTraderBinanceToExecType(const aText: TsgcTraderJSONScanRange;
  out aExecType: TsgcTraderBinanceExecType): Boolean;
var
  vType: TsgcTraderBinanceExecType;
begin
  for vType := Low(CS_BINANCE_EXEC_TYPE) to High(CS_BINANCE_EXEC_TYPE) do
    if aText.Match(CS_BINANCE_EXEC_TYPE[vType]) then
    begin
      aExecType := vType;
      Exit(True);
    end;
  aExecType := bxtUnknown;
  Result := False;
end;

function sgcTraderBinanceToExecType(const S: string;
  out aExecType: TsgcTraderBinanceExecType): Boolean;
begin
  Result := sgcTraderBinanceToExecType(DoRange(S), aExecType);
end;

function sgcTraderBinanceToTimeInForce(const aText: TsgcTraderJSONScanRange;
  out aTimeInForce: TsgcTraderTimeInForce): Boolean;
var
  vIndex: Integer;
begin
  vIndex := DoIndexOf(aText, CS_BINANCE_TIF);
  Result := vIndex >= 0;
  if Result then
    aTimeInForce := CS_BINANCE_TIF_MAP[vIndex]
  else
    aTimeInForce := ttfGTC;
end;

function sgcTraderBinanceToTimeInForce(const S: string;
  out aTimeInForce: TsgcTraderTimeInForce): Boolean;
begin
  Result := sgcTraderBinanceToTimeInForce(DoRange(S), aTimeInForce);
end;

function sgcTraderBinanceToSide(const aText: TsgcTraderJSONScanRange;
  out aSide: TsgcTraderSide): Boolean;
var
  vSide: TsgcTraderSide;
begin
  for vSide := Low(TsgcTraderSide) to High(TsgcTraderSide) do
    if aText.Match(CS_BINANCE_SIDE[vSide]) then
    begin
      aSide := vSide;
      Exit(True);
    end;
  aSide := tsBuy;
  Result := False;
end;

function sgcTraderBinanceToSide(const S: string;
  out aSide: TsgcTraderSide): Boolean;
begin
  Result := sgcTraderBinanceToSide(DoRange(S), aSide);
end;

function sgcTraderBinanceSpotToOrderType(const aText: TsgcTraderJSONScanRange;
  out aType: TsgcTraderOrderType; out aPostOnly: Boolean): Boolean;
var
  vIndex: Integer;
begin
  vIndex := DoIndexOf(aText, CS_BINANCE_SPOT_TYPE);
  Result := vIndex >= 0;
  aPostOnly := vIndex = 2;
  if Result then
    aType := CS_BINANCE_SPOT_TYPE_MAP[vIndex]
  else
    aType := totLimit;
end;

function sgcTraderBinanceSpotToOrderType(const S: string;
  out aType: TsgcTraderOrderType; out aPostOnly: Boolean): Boolean;
begin
  Result := sgcTraderBinanceSpotToOrderType(DoRange(S), aType, aPostOnly);
end;

function sgcTraderBinanceErrorReason(aCode: Integer)
  : TsgcTraderBinanceErrorReason;
begin
  case aCode of
    - 1003, -1015:
      Result := berRateLimit;
    -1021:
      Result := berTimestamp;
    -2010:
      Result := berOrderRejected;
    -2011, -2013:
      Result := berUnknownOrder;
    -1013:
      Result := berFilterFailure;
  else
    Result := berOther;
  end;
end;

function sgcTraderBinanceParseError(const aBody: string;
  out aError: TsgcTraderBinanceError): Boolean;
var
  vRoot, vValue: TJSONValue;
  vObject: TJSONObject;
begin
  aError := Default (TsgcTraderBinanceError);
  Result := False;
  vRoot := TJSONValue.ParseJSONValue(aBody, True);
  if vRoot = nil then
    Exit;
  try
    if not(vRoot is TJSONObject) then
      Exit;
    vObject := TJSONObject(vRoot);
    vValue := vObject.GetValue('error');
    if vValue is TJSONObject then
      vObject := TJSONObject(vValue);
    vValue := vObject.GetValue('code');
    if not(vValue is TJSONNumber) then
      Exit;
    aError.code := TJSONNumber(vValue).AsInt;
    vValue := vObject.GetValue('msg');
    if vValue is TJSONString then
      aError.Msg := TJSONString(vValue).value;
    aError.reason := sgcTraderBinanceErrorReason(aError.code);
    Result := True;
  finally
    vRoot.Free;
  end;
end;

{ ------------------------------------------------------------------------
  System.JSON helpers (cold path)
  ------------------------------------------------------------------------ }

function DoParseRoot(const aBody, aWhat: string): TJSONValue;
begin
  Result := TJSONValue.ParseJSONValue(aBody, True);
  if Result = nil then
    raise EsgcTraderBinance.CreateFmt('%s: invalid JSON', [aWhat]);
end;

function DoObj(aValue: TJSONValue; const aWhat: string): TJSONObject;
begin
  if not(aValue is TJSONObject) then
    raise EsgcTraderBinance.CreateFmt('%s: object expected', [aWhat]);
  Result := TJSONObject(aValue);
end;

function DoArr(aValue: TJSONValue; const aWhat: string): TJSONArray;
begin
  if not(aValue is TJSONArray) then
    raise EsgcTraderBinance.CreateFmt('%s: array expected', [aWhat]);
  Result := TJSONArray(aValue);
end;

function DoStrOpt(aObject: TJSONObject; const aName, aDefault: string): string;
var
  vValue: TJSONValue;
begin
  vValue := aObject.GetValue(aName);
  if vValue is TJSONString then
    Result := TJSONString(vValue).value
  else
    Result := aDefault;
end;

function DoStr(aObject: TJSONObject; const aName: string): string;
var
  vValue: TJSONValue;
begin
  vValue := aObject.GetValue(aName);
  if not(vValue is TJSONString) then
    raise EsgcTraderBinance.CreateFmt('"%s" missing', [aName]);
  Result := TJSONString(vValue).value;
end;

function DoHasInt64(aObject: TJSONObject; const aName: string;
  out aValue: Int64): Boolean;
var
  vValue: TJSONValue;
begin
  vValue := aObject.GetValue(aName);
  Result := vValue is TJSONNumber;
  if Result then
    aValue := TJSONNumber(vValue).AsInt64
  else
    aValue := 0;
end;

function DoInt64(aObject: TJSONObject; const aName: string): Int64;
begin
  if not DoHasInt64(aObject, aName, Result) then
    raise EsgcTraderBinance.CreateFmt('"%s" missing', [aName]);
end;

function DoBool(aObject: TJSONObject; const aName: string): Boolean;
var
  vValue: TJSONValue;
begin
  vValue := aObject.GetValue(aName);
  if not(vValue is TJSONBool) then
    raise EsgcTraderBinance.CreateFmt('"%s" missing', [aName]);
  Result := TJSONBool(vValue).AsBoolean;
end;

function DoTextDec(const aText, aName: string): TsgcTraderDecimal;
begin
  if not TsgcTraderDecimal.TryParse(aText, Result) then
    raise EsgcTraderBinance.CreateFmt('"%s": invalid decimal "%s"',
      [aName, aText]);
end;

function DoDecOpt(aObject: TJSONObject; const aName: string): TsgcTraderDecimal;
var
  vValue: TJSONValue;
begin
  vValue := aObject.GetValue(aName);
  if vValue is TJSONString then
    Result := DoTextDec(TJSONString(vValue).value, aName)
  else
    Result := TsgcTraderDecimal.Zero;
end;

function DoDec(aObject: TJSONObject; const aName: string): TsgcTraderDecimal;
begin
  Result := DoTextDec(DoStr(aObject, aName), aName);
end;

{ an exact multiple of aStep, never rounded }
function DoOnGrid(const aValue, aStep: TsgcTraderDecimal; const aName: string)
  : TsgcTraderDecimal;
var
  vTicks: Int64;
begin
  if (aStep.Sign > 0) and not aValue.TryToTicks(aStep, vTicks) then
    raise EsgcTraderBinance.CreateFmt('"%s": %s is off the grid %s',
      [aName, aValue.ToString, aStep.ToString]);
  Result := aValue;
end;

function DoTextDouble(const aText: string): Double;
begin
  if not sgcTraderJSONScanToDouble(PChar(aText), Length(aText), Result) then
    raise EsgcTraderBinance.CreateFmt('invalid number "%s"', [aText]);
end;

function DoDouble(aObject: TJSONObject; const aName: string): Double;
begin
  Result := DoTextDouble(DoStr(aObject, aName));
end;

function DoInstrument(const aBrokerId: string;
  aInstruments: TsgcTraderInstruments; const aNative: string)
  : TsgcTraderInstrument;
begin
  if (aInstruments = nil) or not aInstruments.TryGetByNative(aBrokerId, tmkSpot,
    aNative, Result) then
    raise EsgcTraderBinance.CreateFmt('unknown symbol %s', [aNative]);
end;

function sgcTraderBinanceParseFilters(const aFilters: TJSONArray)
  : TsgcTraderBinanceFilters;
var
  vItem: TJSONValue;
  vFilter: TJSONObject;
  vType: string;
begin
  Result := Default (TsgcTraderBinanceFilters);
  if aFilters = nil then
    Exit;
  for vItem in aFilters do
  begin
    vFilter := DoObj(vItem, 'filter');
    vType := DoStrOpt(vFilter, 'filterType', '');
    if vType = 'PRICE_FILTER' then
    begin
      Result.PriceTick := DoDecOpt(vFilter, 'tickSize');
      Result.MinPrice := DoDecOpt(vFilter, 'minPrice');
      Result.MaxPrice := DoDecOpt(vFilter, 'maxPrice');
    end
    else if vType = 'LOT_SIZE' then
    begin
      Result.LotStep := DoDecOpt(vFilter, 'stepSize');
      Result.MinQty := DoDecOpt(vFilter, 'minQty');
      Result.MaxQty := DoDecOpt(vFilter, 'maxQty');
    end
    else if vType = 'MARKET_LOT_SIZE' then
    begin
      Result.MarketLotStep := DoDecOpt(vFilter, 'stepSize');
      Result.MarketMinQty := DoDecOpt(vFilter, 'minQty');
      Result.MarketMaxQty := DoDecOpt(vFilter, 'maxQty');
    end
    else if vType = 'NOTIONAL' then
    begin
      Result.minNotional := DoDecOpt(vFilter, 'minNotional');
      Result.MaxNotional := DoDecOpt(vFilter, 'maxNotional');
    end
    else if vType = 'MIN_NOTIONAL' then
    begin
      if vFilter.GetValue('minNotional') <> nil then
        Result.minNotional := DoDecOpt(vFilter, 'minNotional')
      else
        Result.minNotional := DoDecOpt(vFilter, 'notional');
    end;
  end;
end;

{ TsgcTraderBinanceMarket }

function TsgcTraderBinanceMarket.Init(const aInstrument
  : TsgcTraderInstrument): Boolean;
begin
  NativeSymbol := aInstrument.NativeSymbol;
  symbol := aInstrument.symbol.ToString;
  PriceTick := aInstrument.PriceTick;
  LotStep := aInstrument.LotStep;
  Result := (NativeSymbol <> '') and (PriceTick.Sign > 0) and (LotStep.Sign > 0)
    and price.Init(PriceTick) and Qty.Init(LotStep);
end;

{ TsgcTraderBinanceRoute }

function TsgcTraderBinanceRoute.SymbolIs(const aNativeSymbol: string): Boolean;
begin
  Result := (SymbolLen = Length(aNativeSymbol)) and
    ((SymbolLen = 0) or CompareMem(@SymbolChars[0], Pointer(aNativeSymbol),
    SymbolLen * SizeOf(Char)));
end;

function TsgcTraderBinanceRoute.symbol: string;
begin
  SetString(Result, PChar(@SymbolChars[0]), SymbolLen);
end;

{ TsgcTraderBinanceDepthUpdate }

procedure TsgcTraderBinanceDepthUpdate.Init(aCapacity: Integer);
begin
  SetLength(Bids, aCapacity);
  SetLength(Asks, aCapacity);
  EventTime := 0;
  FirstUpdateId := 0;
  FinalUpdateId := 0;
  BidCount := 0;
  AskCount := 0;
end;

{ ------------------------------------------------------------------------
  REST
  ------------------------------------------------------------------------ }

function sgcTraderBinanceParseOrderKinds(aSymbol: TJSONObject;
  aFutures: Boolean): TsgcTraderOrderKinds;
var
  vTypes, vTif, vItem: TJSONValue;
  vName: string;
begin
  Result := [];
  vTypes := aSymbol.GetValue('orderTypes');
  if not(vTypes is TJSONArray) then
    Exit;
  for vItem in TJSONArray(vTypes) do
  begin
    vName := vItem.value;
    if vName = 'MARKET' then
      Include(Result, tokMarket)
    else if vName = 'LIMIT' then
      Include(Result, tokLimit)
    else if vName = 'LIMIT_MAKER' then
      Include(Result, tokLimitMaker)
    else if (vName = 'STOP_LOSS') or (vName = 'STOP_MARKET') then
      Include(Result, tokStopMarket)
    else if (vName = 'STOP_LOSS_LIMIT') or (vName = 'STOP') then
      Include(Result, tokStopLimit)
    else if vName = 'TAKE_PROFIT' then
    begin
      if aFutures then
        Include(Result, tokTakeProfitLimit)
      else
        Include(Result, tokTakeProfitMarket);
    end
    else if vName = 'TAKE_PROFIT_LIMIT' then
      Include(Result, tokTakeProfitLimit)
    else if vName = 'TAKE_PROFIT_MARKET' then
      Include(Result, tokTakeProfitMarket)
    else if vName = 'TRAILING_STOP_MARKET' then
      Include(Result, tokTrailingStop);
  end;
  // ... USD-M: post only is a LIMIT with timeInForce GTX
  if aFutures and (tokLimit in Result) then
  begin
    vTif := aSymbol.GetValue('timeInForce');
    if vTif is TJSONArray then
    begin
      for vItem in TJSONArray(vTif) do
        if vItem.value = 'GTX' then
          Include(Result, tokLimitMaker);
    end
    else
      Include(Result, tokLimitMaker);
  end;
end;

function DoCommissionPart(aObject: TJSONObject; const aPart, aName: string)
  : TsgcTraderDecimal;
var
  vPart, vValue: TJSONValue;
begin
  Result := TsgcTraderDecimal.Zero;
  vPart := aObject.GetValue(aPart);
  if not(vPart is TJSONObject) then
    Exit;
  vValue := TJSONObject(vPart).GetValue(aName);
  if vValue <> nil then
    Result := TsgcTraderDecimal.Parse(vValue.value);
end;

function sgcTraderBinanceParseCommission(const aBody, aNativeSymbol: string;
  out aMaker, aTaker: TsgcTraderDecimal): Boolean;
const
  CS_PARTS: array [0 .. 2] of string = ('standardCommission', 'taxCommission',
    'specialCommission');
var
  vRoot: TJSONValue;
  vObject: TJSONObject;
  i: Integer;
begin
  aMaker := TsgcTraderDecimal.Zero;
  aTaker := TsgcTraderDecimal.Zero;
  vRoot := DoParseRoot(aBody, 'commission');
  try
    vObject := DoObj(vRoot, 'commission');
    Result := (DoStrOpt(vObject, 'symbol', '') = aNativeSymbol) and
      (vObject.GetValue(CS_PARTS[0]) is TJSONObject);
    if not Result then
      Exit;
    for i := Low(CS_PARTS) to High(CS_PARTS) do
    begin
      aMaker := aMaker + DoCommissionPart(vObject, CS_PARTS[i], 'maker');
      aTaker := aTaker + DoCommissionPart(vObject, CS_PARTS[i], 'taker');
    end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderBinanceParseExchangeInfo(const aBody, aBrokerId: string)
  : TArray<TsgcTraderBinanceSymbolInfo>;
var
  vRoot, vItem, vFilters: TJSONValue;
  vSymbols: TJSONArray;
  vObject: TJSONObject;
  vInfo: TsgcTraderBinanceSymbolInfo;
  vCount: Integer;
  vMaker, vTaker: TsgcTraderDecimal;
begin
  Result := nil;
  vMaker := TsgcTraderDecimal.Parse(CS_SGCTRADER_BINANCE_MAKER_FEE);
  vTaker := TsgcTraderDecimal.Parse(CS_SGCTRADER_BINANCE_TAKER_FEE);
  vRoot := DoParseRoot(aBody, 'exchangeInfo');
  try
    vSymbols := DoArr(DoObj(vRoot, 'exchangeInfo').GetValue('symbols'),
      'exchangeInfo symbols');
    SetLength(Result, vSymbols.Count);
    vCount := 0;
    for vItem in vSymbols do
    begin
      vObject := DoObj(vItem, 'exchangeInfo symbol');
      vInfo := Default (TsgcTraderBinanceSymbolInfo);
      vInfo.NativeStatus := DoStr(vObject, 'status');
      vFilters := vObject.GetValue('filters');
      if vFilters is TJSONArray then
        vInfo.Filters := sgcTraderBinanceParseFilters(TJSONArray(vFilters));
      vInfo.instrument.BrokerId := aBrokerId;
      vInfo.instrument.NativeSymbol := DoStr(vObject, 'symbol');
      vInfo.instrument.kind := tmkSpot;
      vInfo.instrument.symbol.Base := UpperCase(DoStr(vObject, 'baseAsset'));
      vInfo.instrument.symbol.Quote := UpperCase(DoStr(vObject, 'quoteAsset'));
      vInfo.instrument.symbol.Settle := '';
      vInfo.instrument.symbol.kind := tmkSpot;
      vInfo.instrument.PriceTick := vInfo.Filters.PriceTick;
      vInfo.instrument.LotStep := vInfo.Filters.LotStep;
      vInfo.instrument.MinQty := vInfo.Filters.MinQty;
      vInfo.instrument.MaxQty := vInfo.Filters.MaxQty;
      vInfo.instrument.minNotional := vInfo.Filters.minNotional;
      vInfo.instrument.ContractSize := TsgcTraderDecimal.Create(1);
      vInfo.instrument.MaxLeverage := 1;
      if (vInfo.NativeStatus = 'TRADING') and (vInfo.Filters.PriceTick.Sign > 0)
        and (vInfo.Filters.LotStep.Sign > 0) then
        vInfo.instrument.Status := tisTrading
      else
        vInfo.instrument.Status := tisHalted;
      vInfo.instrument.OrderKinds := sgcTraderBinanceParseOrderKinds
        (vObject, False);
      sgcTraderSetFees(vInfo.instrument, vMaker, vTaker, True);
      Result[vCount] := vInfo;
      Inc(vCount);
    end;
    SetLength(Result, vCount);
  finally
    vRoot.Free;
  end;
end;

{ levels [["price","qty"],...] as ticks and lots; aGrow lets the array grow
  past its capacity }
function DoReadLevels(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderBinanceMarket;
  var aLevels: TArray<TsgcTraderBookLevel>; out aCount: Integer;
  aGrow: Boolean): Boolean;
var
  vFirst, vField: Boolean;
  vText: TsgcTraderJSONScanRange;
begin
  Result := False;
  aCount := 0;
  if not aScan.BeginArray then
    Exit;
  vFirst := True;
  repeat
    case aScan.NextElement(vFirst) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if aCount >= Length(aLevels) then
    begin
      if not aGrow then
        Exit;
      SetLength(aLevels, 2 * aCount + 16);
    end;
    if not aScan.BeginArray then
      Exit;
    vField := True;
    if (aScan.NextElement(vField) <> jssItem) or not aScan.ReadText(vText) or
      not vText.TryToTicks(aMarket.price, aLevels[aCount].PriceTicks) then
      Exit;
    if (aScan.NextElement(vField) <> jssItem) or not aScan.ReadText(vText) or
      not vText.TryToTicks(aMarket.Qty, aLevels[aCount].QtyLots) then
      Exit;
    if aScan.NextElement(vField) <> jssEnd then
      Exit;
    Inc(aCount);
  until False;
  Result := True;
end;

procedure sgcTraderBinanceParseDepth(const aBody: string;
  const aMarket: TsgcTraderBinanceMarket; out aLastUpdateId: Int64;
  out aBids, aAsks: TArray<TsgcTraderBookLevel>);
var
  vScan: TsgcTraderJSONScan;
  vKey: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
  vSeen: Cardinal;
  vBidCount, vAskCount: Integer;
begin
  aLastUpdateId := 0;
  aBids := nil;
  aAsks := nil;
  vSeen := 0;
  vBidCount := 0;
  vAskCount := 0;
  vScan.Init(aBody);
  vOK := vScan.BeginObject;
  vFirst := True;
  while vOK do
  begin
    case vScan.NextMember(vFirst, vKey) of
      jssError:
        vOK := False;
      jssEnd:
        Break;
    else
      if vKey.Match('lastUpdateId') then
        vOK := DoMark(vSeen, 1) and vScan.ReadInt64(aLastUpdateId)
      else if vKey.Match('bids') then
        vOK := DoMark(vSeen, 2) and DoReadLevels(vScan, aMarket, aBids,
          vBidCount, True)
      else if vKey.Match('asks') then
        vOK := DoMark(vSeen, 4) and DoReadLevels(vScan, aMarket, aAsks,
          vAskCount, True)
      else
        vOK := vScan.SkipValue;
    end;
  end;
  if not(vOK and vScan.Finish and (vSeen = 7)) then
    raise EsgcTraderBinance.CreateFmt
      ('depth %s: invalid body or a level off the grid',
      [aMarket.NativeSymbol]);
  SetLength(aBids, vBidCount);
  SetLength(aAsks, vAskCount);
end;

function sgcTraderBinanceParseKlines(const aBody: string; aNowMs: Int64)
  : TArray<TsgcTraderCandle>;
var
  vRoot: TJSONValue;
  vRows, vRow: TJSONArray;
  i: Integer;
  vCloseTime: Int64;

  function DoCell(aIndex: Integer): TJSONValue;
  begin
    Result := vRow.Items[aIndex];
  end;

  function DoCellInt64(aIndex: Integer): Int64;
  begin
    if not(DoCell(aIndex) is TJSONNumber) then
      raise EsgcTraderBinance.Create('klines: time expected');
    Result := TJSONNumber(DoCell(aIndex)).AsInt64;
  end;

  function DoCellDouble(aIndex: Integer): Double;
  begin
    if not(DoCell(aIndex) is TJSONString) then
      raise EsgcTraderBinance.Create('klines: number expected');
    Result := DoTextDouble(TJSONString(DoCell(aIndex)).value);
  end;

begin
  Result := nil;
  vRoot := DoParseRoot(aBody, 'klines');
  try
    vRows := DoArr(vRoot, 'klines');
    SetLength(Result, vRows.Count);
    for i := 0 to vRows.Count - 1 do
    begin
      vRow := DoArr(vRows.Items[i], 'kline');
      if vRow.Count < 7 then
        raise EsgcTraderBinance.Create('klines: short row');
      Result[i].OpenTime := DoCellInt64(0);
      Result[i].Open := DoCellDouble(1);
      Result[i].High := DoCellDouble(2);
      Result[i].Low := DoCellDouble(3);
      Result[i].Close := DoCellDouble(4);
      Result[i].Volume := DoCellDouble(5);
      vCloseTime := DoCellInt64(6);
      Result[i].Closed := vCloseTime < aNowMs;
    end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderBinanceParseTicker24h(const aBody: string;
  const aMarket: TsgcTraderBinanceMarket): TsgcTraderTicker;
var
  vRoot: TJSONValue;
  vObject: TJSONObject;
begin
  Result := Default (TsgcTraderTicker);
  vRoot := DoParseRoot(aBody, 'ticker/24hr');
  try
    vObject := DoObj(vRoot, 'ticker/24hr');
    if DoStr(vObject, 'symbol') <> aMarket.NativeSymbol then
      raise EsgcTraderBinance.CreateFmt('ticker/24hr: %s expected',
        [aMarket.NativeSymbol]);
    Result.symbol := aMarket.symbol;
    Result.Last := DoDouble(vObject, 'lastPrice');
    Result.Bid := DoDouble(vObject, 'bidPrice');
    Result.Ask := DoDouble(vObject, 'askPrice');
    Result.BidQty := DoDouble(vObject, 'bidQty');
    Result.AskQty := DoDouble(vObject, 'askQty');
    Result.High24h := DoDouble(vObject, 'highPrice');
    Result.Low24h := DoDouble(vObject, 'lowPrice');
    Result.Volume24h := DoDouble(vObject, 'volume');
    Result.QuoteVolume24h := DoDouble(vObject, 'quoteVolume');
    Result.Change24hPct := DoDouble(vObject, 'priceChangePercent');
    Result.Time := DoInt64(vObject, 'closeTime');
  finally
    vRoot.Free;
  end;
end;

function sgcTraderBinanceParseAccount(const aBody: string)
  : TArray<TsgcTraderBalance>;
var
  vRoot, vItem: TJSONValue;
  vBalances: TJSONArray;
  vObject: TJSONObject;
  vBalance: TsgcTraderBalance;
  vCount: Integer;
begin
  Result := nil;
  vRoot := DoParseRoot(aBody, 'account');
  try
    vBalances := DoArr(DoObj(vRoot, 'account').GetValue('balances'),
      'account balances');
    SetLength(Result, vBalances.Count);
    vCount := 0;
    for vItem in vBalances do
    begin
      vObject := DoObj(vItem, 'balance');
      vBalance.Asset := DoStr(vObject, 'asset');
      vBalance.Free := DoDec(vObject, 'free');
      vBalance.Locked := DoDec(vObject, 'locked');
      if vBalance.Free.IsZero and vBalance.Locked.IsZero then
        Continue;
      Result[vCount] := vBalance;
      Inc(vCount);
    end;
    SetLength(Result, vCount);
  finally
    vRoot.Free;
  end;
end;

function DoOrderOf(aObject: TJSONObject; const aBrokerId: string;
  aInstruments: TsgcTraderInstruments;
  var aUnknown: TsgcTraderBinanceUnknownSet;
  out aInstrument: TsgcTraderInstrument): TsgcTraderOrder;
var
  vPostOnly: Boolean;
  vTime: Int64;
begin
  Result := Default (TsgcTraderOrder);
  aInstrument := DoInstrument(aBrokerId, aInstruments,
    DoStr(aObject, 'symbol'));
  Result.symbol := aInstrument.symbol.ToString;
  Result.ExchangeOrderId := IntToStr(DoInt64(aObject, 'orderId'));
  // ... a cancel answers with the new id in clientOrderId
  Result.ClientOrderId := DoStrOpt(aObject, 'origClientOrderId', '');
  if Result.ClientOrderId = '' then
    Result.ClientOrderId := DoStr(aObject, 'clientOrderId');
  if not sgcTraderBinanceToSide(DoStr(aObject, 'side'), Result.Side) then
    raise EsgcTraderBinance.Create('order: invalid side');
  if not sgcTraderBinanceSpotToOrderType(DoStr(aObject, 'type'),
    Result.OrderType, vPostOnly) then
    Include(aUnknown, bukOrderType);
  if not sgcTraderBinanceToTimeInForce(DoStrOpt(aObject, 'timeInForce', 'GTC'),
    Result.TimeInForce) then
    Include(aUnknown, bukTimeInForce);
  if vPostOnly then
    Result.TimeInForce := ttfPostOnly;
  if not sgcTraderBinanceToOrderStatus(DoStr(aObject, 'status'), Result.Status)
  then
    Include(aUnknown, bukStatus);
  Result.price := DoOnGrid(DoDec(aObject, 'price'),
    aInstrument.PriceTick, 'price');
  Result.StopPrice := DoOnGrid(DoDecOpt(aObject, 'stopPrice'),
    aInstrument.PriceTick, 'stopPrice');
  Result.Qty := DoOnGrid(DoDec(aObject, 'origQty'), aInstrument.LotStep,
    'origQty');
  Result.FilledQty := DoOnGrid(DoDec(aObject, 'executedQty'),
    aInstrument.LotStep, 'executedQty');
  Result.AvgFillPrice := DoAvgPrice(DoDecOpt(aObject, 'cummulativeQuoteQty'),
    Result.FilledQty, aInstrument.PriceTick);
  if not DoHasInt64(aObject, 'time', vTime) then
    DoHasInt64(aObject, 'transactTime', vTime);
  Result.CreateTime := vTime;
  if not DoHasInt64(aObject, 'updateTime', vTime) then
    DoHasInt64(aObject, 'transactTime', vTime);
  Result.UpdateTime := vTime;
end;

function sgcTraderBinanceParseOrder(const aBody, aBrokerId: string;
  aInstruments: TsgcTraderInstruments; out aFills: TArray<TsgcTraderFill>;
  var aUnknown: TsgcTraderBinanceUnknownSet): TsgcTraderOrder;
var
  vRoot, vFills, vItem: TJSONValue;
  vObject, vFillObject: TJSONObject;
  vInstrument: TsgcTraderInstrument;
  vFill: TsgcTraderFill;
  vCount: Integer;
begin
  aFills := nil;
  vRoot := DoParseRoot(aBody, 'order');
  try
    vObject := DoObj(vRoot, 'order');
    Result := DoOrderOf(vObject, aBrokerId, aInstruments, aUnknown,
      vInstrument);
    vFills := vObject.GetValue('fills');
    if vFills is TJSONArray then
    begin
      SetLength(aFills, TJSONArray(vFills).Count);
      vCount := 0;
      for vItem in TJSONArray(vFills) do
      begin
        vFillObject := DoObj(vItem, 'fill');
        vFill := Default (TsgcTraderFill);
        vFill.TradeId := IntToStr(DoInt64(vFillObject, 'tradeId'));
        vFill.ExchangeOrderId := Result.ExchangeOrderId;
        vFill.ClientOrderId := Result.ClientOrderId;
        vFill.symbol := Result.symbol;
        vFill.Side := Result.Side;
        vFill.price := DoOnGrid(DoDec(vFillObject, 'price'),
          vInstrument.PriceTick, 'fill price');
        vFill.Qty := DoOnGrid(DoDec(vFillObject, 'qty'), vInstrument.LotStep,
          'fill qty');
        vFill.Fee := DoDecOpt(vFillObject, 'commission');
        vFill.FeeAsset := DoStrOpt(vFillObject, 'commissionAsset', '');
        // ... the fills of a new order answer are the taker side
        vFill.IsMaker := False;
        vFill.Time := Result.UpdateTime;
        aFills[vCount] := vFill;
        Inc(vCount);
      end;
    end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderBinanceParseOpenOrders(const aBody, aBrokerId: string;
  aInstruments: TsgcTraderInstruments;
  var aUnknown: TsgcTraderBinanceUnknownSet): TArray<TsgcTraderOrder>;
var
  vRoot: TJSONValue;
  vOrders: TJSONArray;
  vInstrument: TsgcTraderInstrument;
  i: Integer;
begin
  Result := nil;
  vRoot := DoParseRoot(aBody, 'openOrders');
  try
    vOrders := DoArr(vRoot, 'openOrders');
    SetLength(Result, vOrders.Count);
    for i := 0 to vOrders.Count - 1 do
      Result[i] := DoOrderOf(DoObj(vOrders.Items[i], 'order'), aBrokerId,
        aInstruments, aUnknown, vInstrument);
  finally
    vRoot.Free;
  end;
end;

function sgcTraderBinanceParseMyTrades(const aBody, aBrokerId: string;
  aInstruments: TsgcTraderInstruments): TArray<TsgcTraderFill>;
var
  vRoot: TJSONValue;
  vTrades: TJSONArray;
  vObject: TJSONObject;
  vInstrument: TsgcTraderInstrument;
  i: Integer;
begin
  Result := nil;
  vRoot := DoParseRoot(aBody, 'myTrades');
  try
    vTrades := DoArr(vRoot, 'myTrades');
    SetLength(Result, vTrades.Count);
    for i := 0 to vTrades.Count - 1 do
    begin
      vObject := DoObj(vTrades.Items[i], 'trade');
      vInstrument := DoInstrument(aBrokerId, aInstruments,
        DoStr(vObject, 'symbol'));
      Result[i].TradeId := IntToStr(DoInt64(vObject, 'id'));
      Result[i].ExchangeOrderId := IntToStr(DoInt64(vObject, 'orderId'));
      Result[i].ClientOrderId := '';
      Result[i].symbol := vInstrument.symbol.ToString;
      if DoBool(vObject, 'isBuyer') then
        Result[i].Side := tsBuy
      else
        Result[i].Side := tsSell;
      Result[i].price := DoOnGrid(DoDec(vObject, 'price'),
        vInstrument.PriceTick, 'price');
      Result[i].Qty := DoOnGrid(DoDec(vObject, 'qty'),
        vInstrument.LotStep, 'qty');
      Result[i].Fee := DoDecOpt(vObject, 'commission');
      Result[i].FeeAsset := DoStrOpt(vObject, 'commissionAsset', '');
      Result[i].IsMaker := DoBool(vObject, 'isMaker');
      Result[i].Time := DoInt64(vObject, 'time');
    end;
  finally
    vRoot.Free;
  end;
end;

{ ------------------------------------------------------------------------
  WebSocket scanner helpers (no allocation unless stated)
  ------------------------------------------------------------------------ }

{ the members of one object; single character keys go to aField, an "event"
  or "data" object of the root is scanned with the same handler }
function DoScanObject(var aScan: TsgcTraderJSONScan; aField: TsgcBinanceField;
  aContext: Pointer; aUnwrap: Boolean): Boolean;
var
  vKey: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
begin
  Result := False;
  if not aScan.BeginObject then
    Exit;
  vFirst := True;
  repeat
    case aScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Len = 1 then
      vOK := aField(aScan, vKey.Text[0], aContext)
    else if aUnwrap and (vKey.Match('event') or vKey.Match('data')) then
      vOK := DoScanObject(aScan, aField, aContext, False)
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := True;
end;

function DoScanMessage(const aText: string; aField: TsgcBinanceField;
  aContext: Pointer): Boolean;
var
  vScan: TsgcTraderJSONScan;
begin
  vScan.Init(aText);
  Result := DoScanObject(vScan, aField, aContext, True) and vScan.Finish;
end;

function DoReadEvent(var aScan: TsgcTraderJSONScan;
  aEvent: TsgcTraderBinanceEvent): Boolean;
var
  vText: TsgcTraderJSONScanRange;
begin
  Result := aScan.ReadString(vText) and vText.Match(CS_BINANCE_EVENT[aEvent]);
end;

function DoReadSymbol(var aScan: TsgcTraderJSONScan;
  aMarket: PsgcTraderBinanceMarket): Boolean;
var
  vText: TsgcTraderJSONScanRange;
begin
  Result := aScan.ReadString(vText) and vText.Match(aMarket.NativeSymbol);
end;

function DoReadTicks(var aScan: TsgcTraderJSONScan;
  const aGrid: TsgcTraderJSONScanGrid; out aValue: Int64): Boolean;
var
  vText: TsgcTraderJSONScanRange;
begin
  aValue := 0;
  Result := aScan.ReadText(vText) and vText.TryToTicks(aGrid, aValue);
end;

function DoReadGridDecimal(var aScan: TsgcTraderJSONScan;
  const aGrid: TsgcTraderJSONScanGrid; const aStep: TsgcTraderDecimal;
  out aValue: TsgcTraderDecimal): Boolean;
var
  vTicks: Int64;
begin
  aValue := TsgcTraderDecimal.Zero;
  Result := DoReadTicks(aScan, aGrid, vTicks);
  if Result then
    aValue := TsgcTraderDecimal.FromTicks(vTicks, aStep);
end;

function DoReadDecimal(var aScan: TsgcTraderJSONScan;
  out aValue: TsgcTraderDecimal): Boolean;
var
  vText: TsgcTraderJSONScanRange;
begin
  aValue := TsgcTraderDecimal.Zero;
  Result := aScan.ReadText(vText) and vText.TryToDecimal(aValue);
end;

function DoReadDouble(var aScan: TsgcTraderJSONScan;
  out aValue: Double): Boolean;
var
  vText: TsgcTraderJSONScanRange;
begin
  aValue := 0;
  Result := aScan.ReadText(vText) and vText.TryToDouble(aValue);
end;

{ allocates; null or any other value gives '' }
function DoReadStringOrNull(var aScan: TsgcTraderJSONScan;
  out aValue: string): Boolean;
var
  vSave: TsgcTraderJSONScan;
  vText: TsgcTraderJSONScanRange;
begin
  aValue := '';
  vSave := aScan;
  if aScan.ReadString(vText) then
  begin
    aValue := vText.ToString;
    Result := True;
  end
  else
  begin
    aScan := vSave;
    Result := aScan.SkipValue;
  end;
end;

{ a number, or any other value skipped (aValue unchanged) }
function DoReadInt64Loose(var aScan: TsgcTraderJSONScan;
  var aValue: Int64): Boolean;
var
  vSave: TsgcTraderJSONScan;
  vValue: Int64;
begin
  vSave := aScan;
  if aScan.ReadInt64(vValue) then
  begin
    aValue := vValue;
    Result := True;
  end
  else
  begin
    aScan := vSave;
    Result := aScan.SkipValue;
  end;
end;

{ ------------------------------------------------------------------------
  route
  ------------------------------------------------------------------------ }

const
  cRouteE = $0001;
  cRouteS = $0002;
  cRouteU = $0004;
  cRouteBid = $0008;
  cRouteBidQty = $0010;
  cRouteAsk = $0020;
  cRouteAskQty = $0040;
  cRouteError = $0080;
  cRouteCode = $0100;
  cRouteMsg = $0200;
  cRouteResult = $0400;
  cRouteId = $0800;
  cRouteBook = cRouteS or cRouteU or cRouteBid or cRouteBidQty or cRouteAsk or
    cRouteAskQty;

function DoRouteObject(var aScan: TsgcTraderJSONScan;
  var aRoute: TsgcTraderBinanceRoute; var aSeen: Cardinal;
  aRoot: Boolean): Boolean;
var
  vKey, vText: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
  vEvent: TsgcTraderBinanceEvent;
begin
  Result := False;
  if not aScan.BeginObject then
    Exit;
  vFirst := True;
  repeat
    case aScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Len = 1 then
    begin
      case vKey.Text[0] of
        'e':
          begin
            vOK := DoMark(aSeen, cRouteE) and aScan.ReadString(vText);
            if vOK then
              for vEvent := Succ(bevUnknown) to bevServerShutdown do
                if vText.Match(CS_BINANCE_EVENT[vEvent]) then
                begin
                  aRoute.event := vEvent;
                  Break;
                end;
          end;
        'E':
          vOK := DoReadInt64Loose(aScan, aRoute.EventTime);
        'T':
          vOK := DoReadInt64Loose(aScan, aRoute.Time);
        's':
          begin
            vOK := DoMark(aSeen, cRouteS) and aScan.ReadString(vText) and
              vText.Unescape(@aRoute.SymbolChars[0],
              CS_SGCTRADER_BINANCE_SYMBOL_MAX, aRoute.SymbolLen);
            if not vOK then
              aRoute.SymbolLen := 0;
          end;
        'u':
          vOK := DoMark(aSeen, cRouteU) and aScan.SkipValue;
        'b':
          vOK := DoMark(aSeen, cRouteBid) and aScan.SkipValue;
        'B':
          vOK := DoMark(aSeen, cRouteBidQty) and aScan.SkipValue;
        'a':
          vOK := DoMark(aSeen, cRouteAsk) and aScan.SkipValue;
        'A':
          vOK := DoMark(aSeen, cRouteAskQty) and aScan.SkipValue;
      else
        vOK := aScan.SkipValue;
      end;
    end
    else if not aRoot then
      vOK := aScan.SkipValue
    else if vKey.Match('event') or vKey.Match('data') then
      vOK := DoRouteObject(aScan, aRoute, aSeen, False)
    else if vKey.Match('error') then
      vOK := DoMark(aSeen, cRouteError) and aScan.SkipValue
    else if vKey.Match('code') then
      vOK := DoMark(aSeen, cRouteCode) and aScan.SkipValue
    else if vKey.Match('msg') then
      vOK := DoMark(aSeen, cRouteMsg) and aScan.SkipValue
    else if vKey.Match('result') or vKey.Match('status') then
      vOK := aScan.SkipValue and DoMark(aSeen, cRouteResult)
    else if vKey.Match('id') then
      vOK := DoMark(aSeen, cRouteId) and aScan.SkipValue
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := True;
end;

function sgcTraderBinanceRoute(const aText: string;
  out aRoute: TsgcTraderBinanceRoute): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vSeen: Cardinal;
begin
  aRoute.event := bevUnknown;
  aRoute.EventTime := 0;
  aRoute.Time := 0;
  aRoute.SymbolLen := 0;
  vSeen := 0;
  vScan.Init(aText);
  Result := DoRouteObject(vScan, aRoute, vSeen, True) and vScan.Finish;
  if not Result then
  begin
    aRoute.event := bevUnknown;
    Exit;
  end;
  if DoHas(vSeen, cRouteError) or DoHas(vSeen, cRouteCode or cRouteMsg) then
    aRoute.event := bevError
  else if (aRoute.event = bevUnknown) and not DoHas(vSeen, cRouteE) and
    DoHas(vSeen, cRouteBook) then
    aRoute.event := bevBookTicker
  else if (aRoute.event = bevUnknown) and not DoHas(vSeen, cRouteE) and
    DoHas(vSeen, cRouteId or cRouteResult) then
    aRoute.event := bevResponse;
end;

{ ------------------------------------------------------------------------
  market data
  ------------------------------------------------------------------------ }

function DoDepthField(var aScan: TsgcTraderJSONScan; aKey: Char;
  aContext: Pointer): Boolean;
var
  vCtx: PsgcBinanceContext;
  vUpdate: PsgcTraderBinanceDepthUpdate;
begin
  vCtx := aContext;
  vUpdate := vCtx.Target;
  case aKey of
    'e':
      Result := DoMark(vCtx.Seen, $01) and DoReadEvent(aScan, bevDepthUpdate);
    'E':
      Result := DoMark(vCtx.Seen, $02) and aScan.ReadInt64(vUpdate.EventTime);
    's':
      Result := DoMark(vCtx.Seen, $04) and DoReadSymbol(aScan, vCtx.market);
    'U':
      Result := DoMark(vCtx.Seen, $08) and
        aScan.ReadInt64(vUpdate.FirstUpdateId);
    'u':
      Result := DoMark(vCtx.Seen, $10) and
        aScan.ReadInt64(vUpdate.FinalUpdateId);
    'b':
      Result := DoMark(vCtx.Seen, $20) and DoReadLevels(aScan, vCtx.market^,
        vUpdate.Bids, vUpdate.BidCount, True);
    'a':
      Result := DoMark(vCtx.Seen, $40) and DoReadLevels(aScan, vCtx.market^,
        vUpdate.Asks, vUpdate.AskCount, True);
  else
    Result := aScan.SkipValue;
  end;
end;

function sgcTraderBinanceParseDepthUpdate(const aText: string;
  const aMarket: TsgcTraderBinanceMarket;
  var aUpdate: TsgcTraderBinanceDepthUpdate): Boolean;
var
  vCtx: TsgcBinanceContext;
begin
  aUpdate.EventTime := 0;
  aUpdate.FirstUpdateId := 0;
  aUpdate.FinalUpdateId := 0;
  aUpdate.BidCount := 0;
  aUpdate.AskCount := 0;
  vCtx.market := @aMarket;
  vCtx.Seen := 0;
  vCtx.Target := @aUpdate;
  Result := DoScanMessage(aText, DoDepthField, @vCtx) and (vCtx.Seen = $7F);
  if not Result then
  begin
    aUpdate.BidCount := 0;
    aUpdate.AskCount := 0;
  end;
end;

function DoTradeField(var aScan: TsgcTraderJSONScan; aKey: Char;
  aContext: Pointer): Boolean;
var
  vCtx: PsgcBinanceContext;
  vTrade: PsgcTraderBinanceTrade;
  vText: TsgcTraderJSONScanRange;
begin
  vCtx := aContext;
  vTrade := vCtx.Target;
  case aKey of
    'e':
      begin
        Result := DoMark(vCtx.Seen, $001) and aScan.ReadString(vText);
        if Result then
        begin
          vTrade.Aggregate := vText.Match(CS_BINANCE_EVENT[bevAggTrade]);
          Result := vTrade.Aggregate or vText.Match(CS_BINANCE_EVENT[bevTrade]);
        end;
      end;
    'E':
      Result := DoMark(vCtx.Seen, $002) and aScan.ReadInt64(vTrade.EventTime);
    's':
      Result := DoMark(vCtx.Seen, $004) and DoReadSymbol(aScan, vCtx.market);
    't':
      Result := DoMark(vCtx.Seen, $008) and aScan.ReadInt64(vCtx.TradeId);
    'a':
      Result := DoMark(vCtx.Seen, $010) and aScan.ReadInt64(vCtx.OrderId);
    'p':
      Result := DoMark(vCtx.Seen, $020) and
        DoReadTicks(aScan, vCtx.market.price, vTrade.PriceTicks);
    'q':
      Result := DoMark(vCtx.Seen, $040) and DoReadTicks(aScan, vCtx.market.Qty,
        vTrade.QtyLots);
    'f':
      Result := DoMark(vCtx.Seen, $080) and
        aScan.ReadInt64(vTrade.FirstTradeId);
    'l':
      Result := DoMark(vCtx.Seen, $100) and aScan.ReadInt64(vTrade.LastTradeId);
    'T':
      Result := DoMark(vCtx.Seen, $200) and aScan.ReadInt64(vTrade.TradeTime);
    'm':
      Result := DoMark(vCtx.Seen, $400) and
        aScan.ReadBoolean(vTrade.BuyerIsMaker);
  else
    Result := aScan.SkipValue;
  end;
end;

function sgcTraderBinanceParseTrade(const aText: string;
  const aMarket: TsgcTraderBinanceMarket;
  out aTrade: TsgcTraderBinanceTrade): Boolean;
const
  cRequired = $001 or $002 or $004 or $020 or $040 or $200 or $400;
var
  vCtx: TsgcBinanceContext;
begin
  FillChar(aTrade, SizeOf(aTrade), 0);
  vCtx.market := @aMarket;
  vCtx.Seen := 0;
  vCtx.Target := @aTrade;
  vCtx.TradeId := 0;
  vCtx.OrderId := 0;
  Result := DoScanMessage(aText, DoTradeField, @vCtx) and
    DoHas(vCtx.Seen, cRequired);
  if not Result then
    Exit;
  // ... "t" for trade, "a" (aggregate trade id) for aggTrade
  if aTrade.Aggregate then
  begin
    Result := DoHas(vCtx.Seen, $010);
    aTrade.TradeId := vCtx.OrderId;
  end
  else
  begin
    Result := DoHas(vCtx.Seen, $008);
    aTrade.TradeId := vCtx.TradeId;
  end;
end;

function sgcTraderBinanceToTrade(const aMarket: TsgcTraderBinanceMarket;
  const aTrade: TsgcTraderBinanceTrade): TsgcTraderTrade;
begin
  Result.symbol := aMarket.symbol;
  Result.TradeId := IntToStr(aTrade.TradeId);
  Result.price := TsgcTraderDecimal.FromTicks(aTrade.PriceTicks,
    aMarket.PriceTick);
  Result.Qty := TsgcTraderDecimal.FromTicks(aTrade.QtyLots, aMarket.LotStep);
  // ... the aggressor sells when the buyer is the maker
  if aTrade.BuyerIsMaker then
    Result.Side := tsSell
  else
    Result.Side := tsBuy;
  Result.Time := aTrade.TradeTime;
end;

function DoKlineBodyField(var aScan: TsgcTraderJSONScan; aKey: Char;
  aContext: Pointer): Boolean;
var
  vCtx: PsgcBinanceContext;
  vKline: PsgcTraderBinanceKline;
  vText: TsgcTraderJSONScanRange;
  vInterval: TsgcTraderInterval;
begin
  vCtx := aContext;
  vKline := vCtx.Target;
  case aKey of
    't':
      Result := DoMark(vCtx.Seen, $0010) and
        aScan.ReadInt64(vKline.Candle.OpenTime);
    'T':
      Result := DoMark(vCtx.Seen, $0020) and aScan.ReadInt64(vKline.CloseTime);
    'i':
      begin
        Result := DoMark(vCtx.Seen, $0040) and aScan.ReadString(vText);
        if Result then
        begin
          Result := False;
          for vInterval := Low(TsgcTraderInterval)
            to High(TsgcTraderInterval) do
            if vText.Match(CS_BINANCE_INTERVAL[vInterval]) then
            begin
              vKline.Interval := vInterval;
              Result := True;
              Break;
            end;
        end;
      end;
    'o':
      Result := DoMark(vCtx.Seen, $0080) and
        DoReadDouble(aScan, vKline.Candle.Open);
    'h':
      Result := DoMark(vCtx.Seen, $0100) and
        DoReadDouble(aScan, vKline.Candle.High);
    'l':
      Result := DoMark(vCtx.Seen, $0200) and
        DoReadDouble(aScan, vKline.Candle.Low);
    'c':
      Result := DoMark(vCtx.Seen, $0400) and
        DoReadDouble(aScan, vKline.Candle.Close);
    'v':
      Result := DoMark(vCtx.Seen, $0800) and
        DoReadDouble(aScan, vKline.Candle.Volume);
    'x':
      Result := DoMark(vCtx.Seen, $1000) and
        aScan.ReadBoolean(vKline.Candle.Closed);
  else
    Result := aScan.SkipValue;
  end;
end;

function DoKlineField(var aScan: TsgcTraderJSONScan; aKey: Char;
  aContext: Pointer): Boolean;
var
  vCtx: PsgcBinanceContext;
  vKline: PsgcTraderBinanceKline;
begin
  vCtx := aContext;
  vKline := vCtx.Target;
  case aKey of
    'e':
      Result := DoMark(vCtx.Seen, $0001) and DoReadEvent(aScan, bevKline);
    'E':
      Result := DoMark(vCtx.Seen, $0002) and aScan.ReadInt64(vKline.EventTime);
    's':
      Result := DoMark(vCtx.Seen, $0004) and DoReadSymbol(aScan, vCtx.market);
    'k':
      Result := DoMark(vCtx.Seen, $0008) and
        DoScanObject(aScan, DoKlineBodyField, aContext, False);
  else
    Result := aScan.SkipValue;
  end;
end;

function sgcTraderBinanceParseKline(const aText: string;
  const aMarket: TsgcTraderBinanceMarket;
  out aKline: TsgcTraderBinanceKline): Boolean;
var
  vCtx: TsgcBinanceContext;
begin
  FillChar(aKline, SizeOf(aKline), 0);
  vCtx.market := @aMarket;
  vCtx.Seen := 0;
  vCtx.Target := @aKline;
  Result := DoScanMessage(aText, DoKlineField, @vCtx) and (vCtx.Seen = $1FFF);
end;

function DoTickerField(var aScan: TsgcTraderJSONScan; aKey: Char;
  aContext: Pointer): Boolean;
var
  vCtx: PsgcBinanceContext;
  vTicker: PsgcTraderTicker;
begin
  vCtx := aContext;
  vTicker := vCtx.Target;
  case aKey of
    'e':
      Result := DoMark(vCtx.Seen, $0001) and DoReadEvent(aScan, bevTicker24h);
    'E':
      Result := DoMark(vCtx.Seen, $0002) and aScan.SkipValue;
    's':
      Result := DoMark(vCtx.Seen, $0004) and DoReadSymbol(aScan, vCtx.market);
    'c':
      Result := DoMark(vCtx.Seen, $0008) and DoReadDouble(aScan, vTicker.Last);
    'b':
      Result := DoMark(vCtx.Seen, $0010) and DoReadDouble(aScan, vTicker.Bid);
    'B':
      Result := DoMark(vCtx.Seen, $0020) and
        DoReadDouble(aScan, vTicker.BidQty);
    'a':
      Result := DoMark(vCtx.Seen, $0040) and DoReadDouble(aScan, vTicker.Ask);
    'A':
      Result := DoMark(vCtx.Seen, $0080) and
        DoReadDouble(aScan, vTicker.AskQty);
    'h':
      Result := DoMark(vCtx.Seen, $0100) and
        DoReadDouble(aScan, vTicker.High24h);
    'l':
      Result := DoMark(vCtx.Seen, $0200) and
        DoReadDouble(aScan, vTicker.Low24h);
    'v':
      Result := DoMark(vCtx.Seen, $0400) and
        DoReadDouble(aScan, vTicker.Volume24h);
    'q':
      Result := DoMark(vCtx.Seen, $0800) and
        DoReadDouble(aScan, vTicker.QuoteVolume24h);
    'P':
      Result := DoMark(vCtx.Seen, $1000) and
        DoReadDouble(aScan, vTicker.Change24hPct);
    'C':
      Result := DoMark(vCtx.Seen, $2000) and aScan.ReadInt64(vTicker.Time);
  else
    Result := aScan.SkipValue;
  end;
end;

function sgcTraderBinanceParseTicker(const aText: string;
  const aMarket: TsgcTraderBinanceMarket;
  var aTicker: TsgcTraderTicker): Boolean;
var
  vCtx: TsgcBinanceContext;
begin
  // ... the symbol is shared with the market (reference count, no copy)
  aTicker.symbol := aMarket.symbol;
  vCtx.market := @aMarket;
  vCtx.Seen := 0;
  vCtx.Target := @aTicker;
  Result := DoScanMessage(aText, DoTickerField, @vCtx) and (vCtx.Seen = $3FFF);
end;

function DoBookTickerField(var aScan: TsgcTraderJSONScan; aKey: Char;
  aContext: Pointer): Boolean;
var
  vCtx: PsgcBinanceContext;
  vBook: PsgcTraderBinanceBookTicker;
begin
  vCtx := aContext;
  vBook := vCtx.Target;
  case aKey of
    'e':
      Result := DoMark(vCtx.Seen, $40) and DoReadEvent(aScan, bevBookTicker);
    'u':
      Result := DoMark(vCtx.Seen, $01) and aScan.ReadInt64(vBook.UpdateId);
    's':
      Result := DoMark(vCtx.Seen, $02) and DoReadSymbol(aScan, vCtx.market);
    'b':
      Result := DoMark(vCtx.Seen, $04) and DoReadTicks(aScan, vCtx.market.price,
        vBook.BidTicks);
    'B':
      Result := DoMark(vCtx.Seen, $08) and DoReadTicks(aScan, vCtx.market.Qty,
        vBook.BidLots);
    'a':
      Result := DoMark(vCtx.Seen, $10) and DoReadTicks(aScan, vCtx.market.price,
        vBook.AskTicks);
    'A':
      Result := DoMark(vCtx.Seen, $20) and DoReadTicks(aScan, vCtx.market.Qty,
        vBook.AskLots);
  else
    Result := aScan.SkipValue;
  end;
end;

function sgcTraderBinanceParseBookTicker(const aText: string;
  const aMarket: TsgcTraderBinanceMarket;
  out aBook: TsgcTraderBinanceBookTicker): Boolean;
var
  vCtx: TsgcBinanceContext;
begin
  FillChar(aBook, SizeOf(aBook), 0);
  vCtx.market := @aMarket;
  vCtx.Seen := 0;
  vCtx.Target := @aBook;
  // ... spot sends no "e"; USD-M sends "e":"bookTicker"
  Result := DoScanMessage(aText, DoBookTickerField, @vCtx) and
    DoHas(vCtx.Seen, $3F);
end;

{ ------------------------------------------------------------------------
  user data
  ------------------------------------------------------------------------ }

const
  cExecE = $0000001;
  cExecEventTime = $0000002;
  cExecSymbol = $0000004;
  cExecClientId = $0000008;
  cExecSide = $0000010;
  cExecType = $0000020;
  cExecTif = $0000040;
  cExecQty = $0000080;
  cExecPrice = $0000100;
  cExecStop = $0000200;
  cExecOrigId = $0000400;
  cExecExecType = $0000800;
  cExecStatus = $0001000;
  cExecReason = $0002000;
  cExecOrderId = $0004000;
  cExecLastQty = $0008000;
  cExecCumQty = $0010000;
  cExecLastPrice = $0020000;
  cExecFee = $0040000;
  cExecFeeAsset = $0080000;
  cExecTime = $0100000;
  cExecTradeId = $0200000;
  cExecMaker = $0400000;
  cExecCreated = $0800000;
  cExecQuote = $1000000;
  cExecRequired = cExecE or cExecEventTime or cExecSymbol or cExecClientId or
    cExecSide or cExecType or cExecQty or cExecPrice or cExecExecType or
    cExecStatus or cExecOrderId or cExecCumQty or cExecTime;
  cExecFillRequired = cExecLastQty or cExecLastPrice or cExecTradeId;

function DoExecField(var aScan: TsgcTraderJSONScan; aKey: Char;
  aContext: Pointer): Boolean;
var
  vCtx: PsgcBinanceContext;
  vReport: PsgcTraderBinanceExecution;
  vMarket: PsgcTraderBinanceMarket;
  vText: TsgcTraderJSONScanRange;
begin
  vCtx := aContext;
  vReport := vCtx.Target;
  vMarket := vCtx.market;
  case aKey of
    'e':
      Result := DoMark(vCtx.Seen, cExecE) and
        DoReadEvent(aScan, bevExecutionReport);
    'E':
      Result := DoMark(vCtx.Seen, cExecEventTime) and
        aScan.ReadInt64(vReport.EventTime);
    's':
      Result := DoMark(vCtx.Seen, cExecSymbol) and DoReadSymbol(aScan, vMarket);
    'c':
      begin
        Result := DoMark(vCtx.Seen, cExecClientId) and aScan.ReadString(vText);
        if Result then
          vReport.RequestClientOrderId := vText.ToString;
      end;
    'S':
      Result := DoMark(vCtx.Seen, cExecSide) and aScan.ReadString(vText) and
        sgcTraderBinanceToSide(vText, vReport.order.Side);
    'o':
      begin
        Result := DoMark(vCtx.Seen, cExecType) and aScan.ReadString(vText);
        if Result and not sgcTraderBinanceSpotToOrderType(vText,
          vReport.order.OrderType, vCtx.PostOnly) then
          Include(vReport.unknown, bukOrderType);
      end;
    'f':
      begin
        Result := DoMark(vCtx.Seen, cExecTif) and aScan.ReadString(vText);
        if Result and not sgcTraderBinanceToTimeInForce(vText,
          vReport.order.TimeInForce) then
          Include(vReport.unknown, bukTimeInForce);
      end;
    'q':
      Result := DoMark(vCtx.Seen, cExecQty) and
        DoReadGridDecimal(aScan, vMarket.Qty, vMarket.LotStep,
        vReport.order.Qty);
    'p':
      Result := DoMark(vCtx.Seen, cExecPrice) and
        DoReadGridDecimal(aScan, vMarket.price, vMarket.PriceTick,
        vReport.order.price);
    'P':
      Result := DoMark(vCtx.Seen, cExecStop) and
        DoReadGridDecimal(aScan, vMarket.price, vMarket.PriceTick,
        vReport.order.StopPrice);
    'C':
      Result := DoMark(vCtx.Seen, cExecOrigId) and
        DoReadStringOrNull(aScan, vReport.OrigClientOrderId);
    'x':
      begin
        Result := DoMark(vCtx.Seen, cExecExecType) and aScan.ReadString(vText);
        if Result and not sgcTraderBinanceToExecType(vText, vReport.ExecType)
        then
          Include(vReport.unknown, bukExecType);
      end;
    'X':
      begin
        Result := DoMark(vCtx.Seen, cExecStatus) and aScan.ReadString(vText);
        if Result and not sgcTraderBinanceToOrderStatus(vText,
          vReport.order.Status) then
          Include(vReport.unknown, bukStatus);
      end;
    'r':
      Result := DoMark(vCtx.Seen, cExecReason) and
        DoReadStringOrNull(aScan, vReport.order.RejectReason);
    'i':
      Result := DoMark(vCtx.Seen, cExecOrderId) and
        aScan.ReadInt64(vCtx.OrderId);
    'l':
      Result := DoMark(vCtx.Seen, cExecLastQty) and
        DoReadGridDecimal(aScan, vMarket.Qty, vMarket.LotStep,
        vReport.fill.Qty);
    'z':
      Result := DoMark(vCtx.Seen, cExecCumQty) and
        DoReadGridDecimal(aScan, vMarket.Qty, vMarket.LotStep,
        vReport.order.FilledQty);
    'L':
      Result := DoMark(vCtx.Seen, cExecLastPrice) and
        DoReadGridDecimal(aScan, vMarket.price, vMarket.PriceTick,
        vReport.fill.price);
    'n':
      Result := DoMark(vCtx.Seen, cExecFee) and
        DoReadDecimal(aScan, vReport.fill.Fee);
    'N':
      Result := DoMark(vCtx.Seen, cExecFeeAsset) and
        DoReadStringOrNull(aScan, vReport.fill.FeeAsset);
    'T':
      Result := DoMark(vCtx.Seen, cExecTime) and
        aScan.ReadInt64(vReport.TransactTime);
    't':
      Result := DoMark(vCtx.Seen, cExecTradeId) and
        aScan.ReadInt64(vCtx.TradeId);
    'm':
      Result := DoMark(vCtx.Seen, cExecMaker) and
        aScan.ReadBoolean(vReport.fill.IsMaker);
    'O':
      Result := DoMark(vCtx.Seen, cExecCreated) and
        aScan.ReadInt64(vReport.order.CreateTime);
    'Z':
      Result := DoMark(vCtx.Seen, cExecQuote) and
        DoReadDecimal(aScan, vCtx.Quote);
  else
    Result := aScan.SkipValue;
  end;
end;

function sgcTraderBinanceParseExecutionReport(const aText: string;
  const aMarket: TsgcTraderBinanceMarket;
  out aReport: TsgcTraderBinanceExecution): Boolean;
var
  vCtx: TsgcBinanceContext;
begin
  aReport := Default (TsgcTraderBinanceExecution);
  aReport.ExecType := bxtUnknown;
  vCtx.market := @aMarket;
  vCtx.Seen := 0;
  vCtx.Target := @aReport;
  vCtx.PostOnly := False;
  vCtx.OrderId := 0;
  vCtx.TradeId := -1;
  vCtx.Quote := TsgcTraderDecimal.Zero;
  Result := DoScanMessage(aText, DoExecField, @vCtx) and
    DoHas(vCtx.Seen, cExecRequired);
  if Result and (aReport.ExecType = bxtTrade) then
    Result := DoHas(vCtx.Seen, cExecFillRequired) and (vCtx.TradeId >= 0);
  if not Result then
    Exit;
  if vCtx.PostOnly then
    aReport.order.TimeInForce := ttfPostOnly;
  aReport.order.symbol := aMarket.symbol;
  aReport.order.ExchangeOrderId := IntToStr(vCtx.OrderId);
  if aReport.OrigClientOrderId <> '' then
    aReport.order.ClientOrderId := aReport.OrigClientOrderId
  else
    aReport.order.ClientOrderId := aReport.RequestClientOrderId;
  if aReport.order.RejectReason = 'NONE' then
    aReport.order.RejectReason := '';
  aReport.order.UpdateTime := aReport.TransactTime;
  aReport.order.AvgFillPrice := DoAvgPrice(vCtx.Quote, aReport.order.FilledQty,
    aMarket.PriceTick);
  aReport.HasFill := aReport.ExecType = bxtTrade;
  if vCtx.TradeId >= 0 then
    aReport.fill.TradeId := IntToStr(vCtx.TradeId);
  aReport.fill.ExchangeOrderId := aReport.order.ExchangeOrderId;
  aReport.fill.ClientOrderId := aReport.order.ClientOrderId;
  aReport.fill.symbol := aReport.order.symbol;
  aReport.fill.Side := aReport.order.Side;
  aReport.fill.Time := aReport.TransactTime;
end;

function DoBalanceField(var aScan: TsgcTraderJSONScan; aKey: Char;
  aContext: Pointer): Boolean;
var
  vCtx: PsgcBinanceBalanceContext;
  vText: TsgcTraderJSONScanRange;
begin
  vCtx := aContext;
  case aKey of
    'a':
      begin
        Result := DoMark(vCtx.Seen, 1) and aScan.ReadString(vText);
        if Result then
          vCtx.Balance.Asset := vText.ToString;
      end;
    'f':
      Result := DoMark(vCtx.Seen, 2) and
        DoReadDecimal(aScan, vCtx.Balance.Free);
    'l':
      Result := DoMark(vCtx.Seen, 4) and
        DoReadDecimal(aScan, vCtx.Balance.Locked);
  else
    Result := aScan.SkipValue;
  end;
end;

function DoReadBalances(var aScan: TsgcTraderJSONScan;
  var aBalances: TArray<TsgcTraderBalance>): Boolean;
var
  vFirst: Boolean;
  vCtx: TsgcBinanceBalanceContext;
  vCount: Integer;
begin
  Result := False;
  vCount := 0;
  aBalances := nil;
  if not aScan.BeginArray then
    Exit;
  vFirst := True;
  repeat
    case aScan.NextElement(vFirst) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    vCtx.Seen := 0;
    vCtx.Balance := Default (TsgcTraderBalance);
    if not DoScanObject(aScan, DoBalanceField, @vCtx, False) or (vCtx.Seen <> 7)
    then
      Exit;
    if vCount = Length(aBalances) then
      SetLength(aBalances, 2 * vCount + 4);
    aBalances[vCount] := vCtx.Balance;
    Inc(vCount);
  until False;
  SetLength(aBalances, vCount);
  Result := True;
end;

function DoAccountField(var aScan: TsgcTraderJSONScan; aKey: Char;
  aContext: Pointer): Boolean;
var
  vCtx: PsgcBinanceContext;
  vPosition: PsgcTraderBinanceAccountPosition;
begin
  vCtx := aContext;
  vPosition := vCtx.Target;
  case aKey of
    'e':
      Result := DoMark(vCtx.Seen, 1) and DoReadEvent(aScan, bevAccountPosition);
    'E':
      Result := DoMark(vCtx.Seen, 2) and aScan.ReadInt64(vPosition.EventTime);
    'u':
      Result := DoMark(vCtx.Seen, 4) and aScan.ReadInt64(vPosition.UpdateTime);
    'B':
      Result := DoMark(vCtx.Seen, 8) and
        DoReadBalances(aScan, vPosition.Balances);
  else
    Result := aScan.SkipValue;
  end;
end;

function sgcTraderBinanceParseAccountPosition(const aText: string;
  out aPosition: TsgcTraderBinanceAccountPosition): Boolean;
var
  vCtx: TsgcBinanceContext;
begin
  aPosition := Default (TsgcTraderBinanceAccountPosition);
  vCtx.market := nil;
  vCtx.Seen := 0;
  vCtx.Target := @aPosition;
  Result := DoScanMessage(aText, DoAccountField, @vCtx) and (vCtx.Seen = $0F);
end;

function DoBalanceDeltaField(var aScan: TsgcTraderJSONScan; aKey: Char;
  aContext: Pointer): Boolean;
var
  vCtx: PsgcBinanceContext;
  vDelta: PsgcTraderBinanceBalanceDelta;
  vText: TsgcTraderJSONScanRange;
begin
  vCtx := aContext;
  vDelta := vCtx.Target;
  case aKey of
    'e':
      Result := DoMark(vCtx.Seen, $01) and DoReadEvent(aScan, bevBalanceUpdate);
    'E':
      Result := DoMark(vCtx.Seen, $02) and aScan.ReadInt64(vDelta.EventTime);
    'a':
      begin
        Result := DoMark(vCtx.Seen, $04) and aScan.ReadString(vText);
        if Result then
          vDelta.Asset := vText.ToString;
      end;
    'd':
      Result := DoMark(vCtx.Seen, $08) and DoReadDecimal(aScan, vDelta.Delta);
    'T':
      Result := DoMark(vCtx.Seen, $10) and aScan.ReadInt64(vDelta.ClearTime);
  else
    Result := aScan.SkipValue;
  end;
end;

function sgcTraderBinanceParseBalanceUpdate(const aText: string;
  out aDelta: TsgcTraderBinanceBalanceDelta): Boolean;
var
  vCtx: TsgcBinanceContext;
begin
  aDelta := Default (TsgcTraderBinanceBalanceDelta);
  vCtx.market := nil;
  vCtx.Seen := 0;
  vCtx.Target := @aDelta;
  Result := DoScanMessage(aText, DoBalanceDeltaField, @vCtx) and
    (vCtx.Seen = $1F);
end;

end.
