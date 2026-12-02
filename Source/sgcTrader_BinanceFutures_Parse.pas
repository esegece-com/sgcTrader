{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_BinanceFutures_Parse;

{$I sgcVer.inc}
{ Binance USD-M perpetual futures parse layer: pure functions (no I/O, no
  broker state) that turn fapi and fstream payloads into the unified records
  of sgcTrader_Types. The twin of sgcTrader_Binance_Parse, whose venue common
  helpers it reuses (status, exec type, time in force and side maps, the
  filters, TsgcTraderBinanceMarket, the error record, the unknown set).

  USD-M quantities (origQty, executedQty, positionAmt, q, l, z, pa) are base
  asset units, contract size 1: no contract conversion is needed.

  Spot functions that parse the USD-M payloads unchanged (same shape):
  - REST /fapi/v1/depth: sgcTraderBinanceParseDepth ("E" and "T" skipped).
  - REST /fapi/v1/klines: sgcTraderBinanceParseKlines.
  - WS aggTrade: sgcTraderBinanceParseTrade and sgcTraderBinanceToTrade.
  - WS kline: sgcTraderBinanceParseKline.
  - WS bookTicker: sgcTraderBinanceParseBookTicker (USD-M sends "e", "E" and
  "T", the route returns the times).

  REST (cold path, System.JSON, raise EsgcTraderBinance on a malformed body,
  an unknown symbol or a price or size off the instrument grid)
  - exchangeInfo (PERPETUAL contracts only), premiumIndex, ticker/24hr,
  account (v3), positionRisk (v3; also reads the v2 leverage and
  marginType when present), symbolConfig, leverage, marginType (ack),
  order (POST, DELETE, GET) and openOrders.
  - Position symbols not in the registry are kept with an empty unified
  Symbol and the NativeSymbol set, they are never an error.

  WebSocket (sgcTrader_JSONScan, return False on malformed or off grid
  input, never raise)
  - sgcTraderBinanceFuturesRoute: event kind, symbol ("s", or "o"."s" for
  ORDER_TRADE_UPDATE and forceOrder) and times of any message, raw or in
  the combined stream form ("stream" plus a "data" object).
  - depthUpdate (U, u, pu) and markPriceUpdate do not allocate (the depth
  level arrays grow only when a message has more levels than their
  capacity); 24hrTicker does not allocate either. ORDER_TRADE_UPDATE,
  ACCOUNT_UPDATE and MARGIN_CALL allocate their strings and arrays.
  - forceOrder, listenKeyExpired and TRADE_LITE are routed only. }

interface

uses
  System.SysUtils, System.Generics.Collections, System.JSON,
  // sgc
  sgcTrader_Decimal, sgcTrader_Types, sgcTrader_Instruments,
  sgcTrader_OrderBook,
  sgcTrader_JSONScan, sgcTrader_Binance_Parse;

type
  TsgcTraderBinanceFuturesEvent = (bfeUnknown, bfeDepthUpdate, bfeAggTrade,
    bfeKline, bfeMarkPrice, bfeTicker24h, bfeBookTicker, bfeForceOrder,
    bfeOrderUpdate, bfeAccountUpdate, bfeMarginCall, bfeListenKeyExpired,
    bfeTradeLite, bfeResponse, bfeError);

  { the fstream path that serves a stream: /public (book), /market (trades,
    tickers, mark price, klines, liquidations), /private (user data) }
  TsgcTraderBinanceFuturesEndpoint = (bfpUnknown, bfpPublic, bfpMarket,
    bfpPrivate);

  TsgcTraderBinancePositionSide = (bpsBoth, bpsLong, bpsShort);

  TsgcTraderBinanceFuturesRoute = record
    Event: TsgcTraderBinanceFuturesEvent;
    EventTime: Int64;
    { root "T": transaction time, the next funding time of markPriceUpdate }
    Time: Int64;
    SymbolLen: Integer;
    SymbolChars: array [0 .. CS_SGCTRADER_BINANCE_SYMBOL_MAX - 1] of Char;
    function SymbolIs(const aNativeSymbol: string): Boolean;
    function Symbol: string;
  end;

  { U, u and pu feed the bspBinanceFutures book policy through SeqInfo;
    pass Slice(Bids, BidCount) and Slice(Asks, AskCount) to ApplyDelta }
  TsgcTraderBinanceFuturesDepthUpdate = record
    EventTime: Int64;
    TransactTime: Int64;
    FirstUpdateId: Int64;
    FinalUpdateId: Int64;
    PrevFinalUpdateId: Int64;
    Bids: TArray<TsgcTraderBookLevel>;
    Asks: TArray<TsgcTraderBookLevel>;
    BidCount: Integer;
    AskCount: Integer;
    procedure Init(aCapacity: Integer);
    function SeqInfo: TsgcTraderBookSeqInfo;
  end;

  { markPriceUpdate and premiumIndex; the mark and index prices are not on
    the tick grid, they are display and PnL values }
  TsgcTraderBinanceFuturesMarkPrice = record
    EventTime: Int64;
    Funding: TsgcTraderFunding;
    EstimatedSettlePrice: Double;
  end;

  TsgcTraderBinanceFuturesOrder = record
    Order: TsgcTraderOrder;
    PositionSide: TsgcTraderBinancePositionSide;
    ClosePosition: Boolean;
  end;

  { ORDER_TRADE_UPDATE. Liquidation is True for x = CALCULATED (a liquidation
    execution), reported as bxtTrade. HasFill is True for a trade execution
    with a last filled quantity above zero. Order.AvgFillPrice ("ap") and
    RealizedProfit ("rp") are exact decimals, not on the tick grid. }
  TsgcTraderBinanceFuturesExecution = record
    EventTime: Int64;
    TransactTime: Int64;
    ExecType: TsgcTraderBinanceExecType;
    Liquidation: Boolean;
    Order: TsgcTraderOrder;
    PositionSide: TsgcTraderBinancePositionSide;
    ClosePosition: Boolean;
    RealizedProfit: TsgcTraderDecimal;
    HasFill: Boolean;
    Fill: TsgcTraderFill;
    Unknown: TsgcTraderBinanceUnknownSet;
  end;

  { an asset of GET /fapi/v3/account }
  TsgcTraderBinanceFuturesAsset = record
    Asset: string;
    WalletBalance: TsgcTraderDecimal;
    UnrealizedProfit: TsgcTraderDecimal;
    MarginBalance: TsgcTraderDecimal;
    CrossWalletBalance: TsgcTraderDecimal;
    AvailableBalance: TsgcTraderDecimal;
    MaxWithdrawAmount: TsgcTraderDecimal;
    UpdateTime: Int64;
  end;

  { a "B" item of ACCOUNT_UPDATE }
  TsgcTraderBinanceFuturesBalanceUpdate = record
    Asset: string;
    WalletBalance: TsgcTraderDecimal;
    CrossWalletBalance: TsgcTraderDecimal;
    BalanceChange: TsgcTraderDecimal;
  end;

  { Position.Qty is signed (long positive) in base units; Position.Symbol is
    empty when NativeSymbol is not in the registry. Position.Margin is the
    isolated wallet of an isolated position, else the initial margin.
    Position.Leverage is 0 unless the body carries it (v2, symbolConfig). }
  TsgcTraderBinanceFuturesPosition = record
    NativeSymbol: string;
    PositionSide: TsgcTraderBinancePositionSide;
    Position: TsgcTraderPosition;
    MaintMargin: Double;
  end;

  { symbolConfig item; the leverage answer has no MarginMode (left tmmCross) }
  TsgcTraderBinanceFuturesSymbolConfig = record
    NativeSymbol: string;
    Leverage: Integer;
    MarginMode: TsgcTraderMarginMode;
    MaxNotional: TsgcTraderDecimal;
  end;

  TsgcTraderBinanceFuturesAccountUpdate = record
    EventTime: Int64;
    TransactTime: Int64;
    { "m": DEPOSIT, WITHDRAW, ORDER, FUNDING_FEE, MARGIN_TRANSFER, ... }
    Reason: string;
    Balances: TArray<TsgcTraderBinanceFuturesBalanceUpdate>;
    Positions: TArray<TsgcTraderBinanceFuturesPosition>;
  end;

  TsgcTraderBinanceFuturesMarginCall = record
    EventTime: Int64;
    CrossWalletBalance: TsgcTraderDecimal;
    Positions: TArray<TsgcTraderBinanceFuturesPosition>;
  end;

  { venue maps }
  { MARKET, LIMIT, STOP, STOP_MARKET, TAKE_PROFIT, TAKE_PROFIT_MARKET; an
    unknown type (TRAILING_STOP_MARKET, LIQUIDATION) gives totLimit and False }
function sgcTraderBinanceFuturesToOrderType(const aText
  : TsgcTraderJSONScanRange; out aType: TsgcTraderOrderType): Boolean; overload;
function sgcTraderBinanceFuturesToOrderType(const S: string;
  out aType: TsgcTraderOrderType): Boolean; overload;
function sgcTraderBinanceToPositionSide(const aText: TsgcTraderJSONScanRange;
  out aSide: TsgcTraderBinancePositionSide): Boolean; overload;
function sgcTraderBinanceToPositionSide(const S: string;
  out aSide: TsgcTraderBinancePositionSide): Boolean; overload;
function sgcTraderBinanceFuturesErrorReason(aCode: Integer)
  : TsgcTraderBinanceErrorReason;
{ False when aBody is not an error body; the success answer (code 200) and
  any code >= 0 are not an error }
function sgcTraderBinanceFuturesParseError(const aBody: string;
  out aError: TsgcTraderBinanceError): Boolean;
{ True for the success answer of marginType and similar calls; False with
  aError filled (code 0 when the body is not an error body either) }
function sgcTraderBinanceFuturesParseAck(const aBody: string;
  out aError: TsgcTraderBinanceError): Boolean;
{ stream name as subscribed ("btcusdt@depth@100ms", "!markPrice@arr@1s");
  a name without "@" is a listenKey (user data) }
function sgcTraderBinanceFuturesStreamEndpoint(const aStream: string)
  : TsgcTraderBinanceFuturesEndpoint;
function sgcTraderBinanceFuturesEventEndpoint
  (aEvent: TsgcTraderBinanceFuturesEvent): TsgcTraderBinanceFuturesEndpoint;

{ REST }
{ PERPETUAL contracts only; Status is tisTrading only for TRADING with a
  valid tick and lot step; MaxLeverage 0 (unknown, see leverageBracket) }
function sgcTraderBinanceFuturesParseExchangeInfo(const aBody,
  aBrokerId: string): TArray<TsgcTraderBinanceSymbolInfo>;

const
  { the public default fees of Binance USD-M Futures (regular user), replaced
    by the account rates when the broker has keys }
  CS_SGCTRADER_BINANCE_USDM_MAKER_FEE = '0.0002';
  CS_SGCTRADER_BINANCE_USDM_TAKER_FEE = '0.0005';

  { GET /fapi/v1/commissionRate: makerCommissionRate and takerCommissionRate;
    False when the answer is not for aNativeSymbol }
function sgcTraderBinanceFuturesParseCommissionRate(const aBody,
  aNativeSymbol: string; out aMaker, aTaker: TsgcTraderDecimal): Boolean;
function sgcTraderBinanceFuturesParsePremiumIndex(const aBody: string;
  const aMarket: TsgcTraderBinanceMarket): TsgcTraderBinanceFuturesMarkPrice;
{ the answer has no bid and ask: they stay zero (take them from bookTicker) }
function sgcTraderBinanceFuturesParseTicker24h(const aBody: string;
  const aMarket: TsgcTraderBinanceMarket): TsgcTraderTicker;
{ assets with wallet and available balance both zero are skipped }
function sgcTraderBinanceFuturesParseAccount(const aBody: string)
  : TArray<TsgcTraderBinanceFuturesAsset>;
{ Free = available balance, Locked = wallet - available when positive }
function sgcTraderBinanceFuturesToBalance(const aAsset
  : TsgcTraderBinanceFuturesAsset): TsgcTraderBalance;
{ v3 has no leverage and no marginType: MarginMode is isolated when the
  isolated wallet is not zero; apply symbolConfig for the exact values }
function sgcTraderBinanceFuturesParsePositionRisk(const aBody,
  aBrokerId: string; aInstruments: TsgcTraderInstruments)
  : TArray<TsgcTraderBinanceFuturesPosition>;
function sgcTraderBinanceFuturesParseSymbolConfig(const aBody: string)
  : TArray<TsgcTraderBinanceFuturesSymbolConfig>;
function sgcTraderBinanceFuturesParseLeverage(const aBody: string)
  : TsgcTraderBinanceFuturesSymbolConfig;
{ sets Leverage and MarginMode of every position whose native symbol has a
  config }
procedure sgcTraderBinanceFuturesApplySymbolConfig(var aPositions
  : TArray<TsgcTraderBinanceFuturesPosition>;
  const aConfigs: TArray<TsgcTraderBinanceFuturesSymbolConfig>);
{ the answer of POST, DELETE and GET /fapi/v1/order; unmapped values are
  added to aUnknown }
function sgcTraderBinanceFuturesParseOrder(const aBody, aBrokerId: string;
  aInstruments: TsgcTraderInstruments;
  var aUnknown: TsgcTraderBinanceUnknownSet): TsgcTraderBinanceFuturesOrder;
function sgcTraderBinanceFuturesParseOpenOrders(const aBody, aBrokerId: string;
  aInstruments: TsgcTraderInstruments;
  var aUnknown: TsgcTraderBinanceUnknownSet)
  : TArray<TsgcTraderBinanceFuturesOrder>;
{ the answer of GET /fapi/v1/userTrades (the trades of one order when
  orderId is sent); the client order id is not in the answer }
function sgcTraderBinanceFuturesParseUserTrades(const aBody, aBrokerId: string;
  aInstruments: TsgcTraderInstruments): TArray<TsgcTraderFill>;

{ WebSocket }
{ False only for malformed JSON; an unknown event gives bfeUnknown }
function sgcTraderBinanceFuturesRoute(const aText: string;
  out aRoute: TsgcTraderBinanceFuturesRoute): Boolean;
function sgcTraderBinanceFuturesParseDepthUpdate(const aText: string;
  const aMarket: TsgcTraderBinanceMarket;
  var aUpdate: TsgcTraderBinanceFuturesDepthUpdate): Boolean;
function sgcTraderBinanceFuturesParseMarkPrice(const aText: string;
  const aMarket: TsgcTraderBinanceMarket;
  var aMark: TsgcTraderBinanceFuturesMarkPrice): Boolean;
{ Bid, Ask, BidQty and AskQty are left unchanged (not in the event) }
function sgcTraderBinanceFuturesParseTicker(const aText: string;
  const aMarket: TsgcTraderBinanceMarket;
  var aTicker: TsgcTraderTicker): Boolean;
function sgcTraderBinanceFuturesParseOrderUpdate(const aText: string;
  const aMarket: TsgcTraderBinanceMarket;
  out aReport: TsgcTraderBinanceFuturesExecution): Boolean;
function sgcTraderBinanceFuturesParseAccountUpdate(const aText,
  aBrokerId: string; aInstruments: TsgcTraderInstruments;
  out aUpdate: TsgcTraderBinanceFuturesAccountUpdate): Boolean;
function sgcTraderBinanceFuturesParseMarginCall(const aText, aBrokerId: string;
  aInstruments: TsgcTraderInstruments;
  out aCall: TsgcTraderBinanceFuturesMarginCall): Boolean;

implementation

type
  PsgcTraderBinanceMarket = ^TsgcTraderBinanceMarket;
  PsgcTraderBinanceFuturesDepthUpdate = ^TsgcTraderBinanceFuturesDepthUpdate;
  PsgcTraderBinanceFuturesMarkPrice = ^TsgcTraderBinanceFuturesMarkPrice;
  PsgcTraderTicker = ^TsgcTraderTicker;
  PsgcTraderBinanceFuturesExecution = ^TsgcTraderBinanceFuturesExecution;
  PsgcTraderBinanceFuturesAccountUpdate = ^
    TsgcTraderBinanceFuturesAccountUpdate;
  PsgcTraderBinanceFuturesMarginCall = ^TsgcTraderBinanceFuturesMarginCall;

  { handler of one member; it must consume the value }
  TsgcFuturesField = function(var aScan: TsgcTraderJSONScan;
    const aKey: TsgcTraderJSONScanRange; aContext: Pointer): Boolean;

  TsgcFuturesContext = record
    Market: PsgcTraderBinanceMarket;
    Seen: Cardinal;
    Body: Cardinal;
    Target: Pointer;
    OrderId: Int64;
    TradeId: Int64;
  end;

  PsgcFuturesContext = ^TsgcFuturesContext;

  TsgcFuturesItemContext = record
    Seen: Cardinal;
    Position: TsgcTraderBinanceFuturesPosition;
    Balance: TsgcTraderBinanceFuturesBalanceUpdate;
    IsolatedWallet: TsgcTraderDecimal;
  end;

  PsgcFuturesItemContext = ^TsgcFuturesItemContext;

const
  CS_FUTURES_EVENT: array [TsgcTraderBinanceFuturesEvent] of string = ('',
    'depthUpdate', 'aggTrade', 'kline', 'markPriceUpdate', '24hrTicker',
    'bookTicker', 'forceOrder', 'ORDER_TRADE_UPDATE', 'ACCOUNT_UPDATE',
    'MARGIN_CALL', 'listenKeyExpired', 'TRADE_LITE', '', '');
  CS_FUTURES_TYPE: array [0 .. 5] of string = ('MARKET', 'LIMIT', 'STOP',
    'STOP_MARKET', 'TAKE_PROFIT', 'TAKE_PROFIT_MARKET');
  CS_FUTURES_TYPE_MAP: array [0 .. 5] of TsgcTraderOrderType = (totMarket,
    totLimit, totStopLimit, totStopMarket, totTakeProfitLimit,
    totTakeProfitMarket);
  CS_POSITION_SIDE: array [TsgcTraderBinancePositionSide] of string = ('BOTH',
    'LONG', 'SHORT');
  CS_EXEC_CALCULATED = 'CALCULATED';

  { ------------------------------------------------------------------------
    shared helpers
    ------------------------------------------------------------------------ }

function DoRange(const S: string): TsgcTraderJSONScanRange;
begin
  Result.Text := PChar(S);
  Result.Len := Length(S);
  Result.Escaped := False;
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

function DoKeyIs(const aKey: TsgcTraderJSONScanRange; aChar: Char)
  : Boolean; inline;
begin
  Result := (aKey.Len = 1) and (aKey.Text[0] = aChar);
end;

{ ------------------------------------------------------------------------
  venue maps
  ------------------------------------------------------------------------ }

function sgcTraderBinanceFuturesToOrderType(const aText
  : TsgcTraderJSONScanRange; out aType: TsgcTraderOrderType): Boolean;
var
  i: Integer;
begin
  for i := Low(CS_FUTURES_TYPE) to High(CS_FUTURES_TYPE) do
    if aText.Match(CS_FUTURES_TYPE[i]) then
    begin
      aType := CS_FUTURES_TYPE_MAP[i];
      Exit(True);
    end;
  aType := totLimit;
  Result := False;
end;

function sgcTraderBinanceFuturesToOrderType(const S: string;
  out aType: TsgcTraderOrderType): Boolean;
begin
  Result := sgcTraderBinanceFuturesToOrderType(DoRange(S), aType);
end;

function sgcTraderBinanceToPositionSide(const aText: TsgcTraderJSONScanRange;
  out aSide: TsgcTraderBinancePositionSide): Boolean;
var
  vSide: TsgcTraderBinancePositionSide;
begin
  for vSide := Low(TsgcTraderBinancePositionSide)
    to High(TsgcTraderBinancePositionSide) do
    if aText.Match(CS_POSITION_SIDE[vSide]) then
    begin
      aSide := vSide;
      Exit(True);
    end;
  aSide := bpsBoth;
  Result := False;
end;

function sgcTraderBinanceToPositionSide(const S: string;
  out aSide: TsgcTraderBinancePositionSide): Boolean;
begin
  Result := sgcTraderBinanceToPositionSide(DoRange(S), aSide);
end;

function sgcTraderBinanceFuturesErrorReason(aCode: Integer)
  : TsgcTraderBinanceErrorReason;
begin
  case aCode of
    - 1003, -1008, -1015:
      Result := berRateLimit;
    -1021:
      Result := berTimestamp;
    -2010, -2019, -2021, -2022, -5021, -5022:
      Result := berOrderRejected;
    -2011, -2013:
      Result := berUnknownOrder;
    -4003, -4004, -4005, -4013, -4014, -4023, -4024, -4164:
      Result := berFilterFailure;
  else
    Result := berOther;
  end;
end;

function sgcTraderBinanceFuturesParseError(const aBody: string;
  out aError: TsgcTraderBinanceError): Boolean;
begin
  Result := sgcTraderBinanceParseError(aBody, aError) and (aError.code < 0);
  if Result then
    aError.Reason := sgcTraderBinanceFuturesErrorReason(aError.code)
  else
    aError := Default (TsgcTraderBinanceError);
end;

function sgcTraderBinanceFuturesParseAck(const aBody: string;
  out aError: TsgcTraderBinanceError): Boolean;
begin
  Result := sgcTraderBinanceParseError(aBody, aError) and (aError.code = 200);
  if Result then
    aError := Default (TsgcTraderBinanceError)
  else if not sgcTraderBinanceFuturesParseError(aBody, aError) then
    aError := Default (TsgcTraderBinanceError);
end;

function sgcTraderBinanceFuturesStreamEndpoint(const aStream: string)
  : TsgcTraderBinanceFuturesEndpoint;
var
  vName: string;
  vPos: Integer;
begin
  Result := bfpUnknown;
  vName := LowerCase(aStream);
  if vName = '' then
    Exit;
  // ... the ! streams carry no symbol, a name without @ is a listenKey
  if vName[1] = '!' then
    Delete(vName, 1, 1)
  else
  begin
    vPos := Pos('@', vName);
    if vPos = 0 then
      Exit(bfpPrivate);
    Delete(vName, 1, vPos);
  end;
  // ... drop the update speed or the @arr suffix
  vPos := Pos('@', vName);
  if vPos > 0 then
    SetLength(vName, vPos - 1);
  if (vName = 'bookticker') or vName.StartsWith('depth') then
    Result := bfpPublic
  else if (vName = 'aggtrade') or (vName = 'markprice') or
    (vName = 'miniticker') or (vName = 'ticker') or (vName = 'forceorder') or
    vName.StartsWith('kline') then
    Result := bfpMarket;
end;

function sgcTraderBinanceFuturesEventEndpoint
  (aEvent: TsgcTraderBinanceFuturesEvent): TsgcTraderBinanceFuturesEndpoint;
begin
  case aEvent of
    bfeDepthUpdate, bfeBookTicker:
      Result := bfpPublic;
    bfeAggTrade, bfeKline, bfeMarkPrice, bfeTicker24h, bfeForceOrder:
      Result := bfpMarket;
    bfeOrderUpdate, bfeAccountUpdate, bfeMarginCall, bfeListenKeyExpired,
      bfeTradeLite:
      Result := bfpPrivate;
  else
    Result := bfpUnknown;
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
    Result := TJSONString(vValue).Value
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
  Result := TJSONString(vValue).Value;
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

function DoBoolOpt(aObject: TJSONObject; const aName: string): Boolean;
var
  vValue: TJSONValue;
begin
  vValue := aObject.GetValue(aName);
  Result := (vValue is TJSONBool) and TJSONBool(vValue).AsBoolean;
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
  if (vValue is TJSONString) and (TJSONString(vValue).Value <> '') then
    Result := DoTextDec(TJSONString(vValue).Value, aName)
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

{ an absent or empty value gives 0 }
function DoDoubleOpt(aObject: TJSONObject; const aName: string): Double;
var
  vText: string;
begin
  vText := DoStrOpt(aObject, aName, '');
  if vText = '' then
    Result := 0
  else
    Result := DoTextDouble(vText);
end;

function DoTryInstrument(const aBrokerId: string;
  aInstruments: TsgcTraderInstruments; const aNative: string;
  out aInstrument: TsgcTraderInstrument): Boolean;
begin
  Result := (aInstruments <> nil) and aInstruments.TryGetByNative(aBrokerId,
    tmkLinearPerp, aNative, aInstrument);
end;

function DoUnifiedSymbol(const aBrokerId: string;
  aInstruments: TsgcTraderInstruments; const aNative: string): string;
var
  vInstrument: TsgcTraderInstrument;
begin
  if DoTryInstrument(aBrokerId, aInstruments, aNative, vInstrument) then
    Result := vInstrument.Symbol.ToString
  else
    Result := '';
end;

function DoMarginMode(const aText: string;
  out aMode: TsgcTraderMarginMode): Boolean;
begin
  Result := True;
  if SameText(aText, 'ISOLATED') then
    aMode := tmmIsolated
  else if SameText(aText, 'CROSSED') or SameText(aText, 'CROSS') then
    aMode := tmmCross
  else
  begin
    aMode := tmmCross;
    Result := False;
  end;
end;

{ TsgcTraderBinanceFuturesRoute }

function TsgcTraderBinanceFuturesRoute.SymbolIs(const aNativeSymbol
  : string): Boolean;
begin
  Result := (SymbolLen = Length(aNativeSymbol)) and
    ((SymbolLen = 0) or CompareMem(@SymbolChars[0], Pointer(aNativeSymbol),
    SymbolLen * SizeOf(Char)));
end;

function TsgcTraderBinanceFuturesRoute.Symbol: string;
begin
  SetString(Result, PChar(@SymbolChars[0]), SymbolLen);
end;

{ TsgcTraderBinanceFuturesDepthUpdate }

procedure TsgcTraderBinanceFuturesDepthUpdate.Init(aCapacity: Integer);
begin
  SetLength(Bids, aCapacity);
  SetLength(Asks, aCapacity);
  EventTime := 0;
  TransactTime := 0;
  FirstUpdateId := 0;
  FinalUpdateId := 0;
  PrevFinalUpdateId := 0;
  BidCount := 0;
  AskCount := 0;
end;

function TsgcTraderBinanceFuturesDepthUpdate.SeqInfo: TsgcTraderBookSeqInfo;
begin
  Result := Default (TsgcTraderBookSeqInfo);
  Result.FirstId := FirstUpdateId;
  Result.LastId := FinalUpdateId;
  Result.PrevLastId := PrevFinalUpdateId;
  Result.EventTime := EventTime;
end;

{ ------------------------------------------------------------------------
  REST
  ------------------------------------------------------------------------ }

function sgcTraderBinanceFuturesParseCommissionRate(const aBody,
  aNativeSymbol: string; out aMaker, aTaker: TsgcTraderDecimal): Boolean;
var
  vRoot: TJSONValue;
  vObject: TJSONObject;
begin
  aMaker := TsgcTraderDecimal.Zero;
  aTaker := TsgcTraderDecimal.Zero;
  vRoot := DoParseRoot(aBody, 'commissionRate');
  try
    vObject := DoObj(vRoot, 'commissionRate');
    Result := DoStrOpt(vObject, 'symbol', '') = aNativeSymbol;
    if not Result then
      Exit;
    aMaker := TsgcTraderDecimal.Parse(DoStr(vObject, 'makerCommissionRate'));
    aTaker := TsgcTraderDecimal.Parse(DoStr(vObject, 'takerCommissionRate'));
  finally
    vRoot.Free;
  end;
end;

function sgcTraderBinanceFuturesParseExchangeInfo(const aBody,
  aBrokerId: string): TArray<TsgcTraderBinanceSymbolInfo>;
var
  vRoot, vItem, vFilters: TJSONValue;
  vSymbols: TJSONArray;
  vObject: TJSONObject;
  vInfo: TsgcTraderBinanceSymbolInfo;
  vCount: Integer;
  vMaker, vTaker: TsgcTraderDecimal;
begin
  Result := nil;
  vMaker := TsgcTraderDecimal.Parse(CS_SGCTRADER_BINANCE_USDM_MAKER_FEE);
  vTaker := TsgcTraderDecimal.Parse(CS_SGCTRADER_BINANCE_USDM_TAKER_FEE);
  vRoot := DoParseRoot(aBody, 'exchangeInfo');
  try
    vSymbols := DoArr(DoObj(vRoot, 'exchangeInfo').GetValue('symbols'),
      'exchangeInfo symbols');
    SetLength(Result, vSymbols.Count);
    vCount := 0;
    for vItem in vSymbols do
    begin
      vObject := DoObj(vItem, 'exchangeInfo symbol');
      // ... v1 lists perpetual contracts only
      if DoStrOpt(vObject, 'contractType', '') <> 'PERPETUAL' then
        Continue;
      vInfo := Default (TsgcTraderBinanceSymbolInfo);
      vInfo.NativeStatus := DoStr(vObject, 'status');
      vFilters := vObject.GetValue('filters');
      if vFilters is TJSONArray then
        vInfo.Filters := sgcTraderBinanceParseFilters(TJSONArray(vFilters));
      vInfo.Instrument.BrokerId := aBrokerId;
      vInfo.Instrument.NativeSymbol := DoStr(vObject, 'symbol');
      vInfo.Instrument.Kind := tmkLinearPerp;
      vInfo.Instrument.Symbol.Base := UpperCase(DoStr(vObject, 'baseAsset'));
      vInfo.Instrument.Symbol.Quote := UpperCase(DoStr(vObject, 'quoteAsset'));
      vInfo.Instrument.Symbol.Settle :=
        UpperCase(DoStr(vObject, 'marginAsset'));
      vInfo.Instrument.Symbol.Kind := tmkLinearPerp;
      vInfo.Instrument.PriceTick := vInfo.Filters.PriceTick;
      vInfo.Instrument.LotStep := vInfo.Filters.LotStep;
      vInfo.Instrument.MinQty := vInfo.Filters.MinQty;
      vInfo.Instrument.MaxQty := vInfo.Filters.MaxQty;
      vInfo.Instrument.MinNotional := vInfo.Filters.MinNotional;
      // ... USD-M quantities are base asset units
      vInfo.Instrument.ContractSize := TsgcTraderDecimal.Create(1);
      vInfo.Instrument.MaxLeverage := 0;
      if (vInfo.NativeStatus = 'TRADING') and (vInfo.Filters.PriceTick.Sign > 0)
        and (vInfo.Filters.LotStep.Sign > 0) then
        vInfo.Instrument.Status := tisTrading
      else
        vInfo.Instrument.Status := tisHalted;
      vInfo.Instrument.OrderKinds := sgcTraderBinanceParseOrderKinds
        (vObject, True);
      sgcTraderSetFees(vInfo.Instrument, vMaker, vTaker, True);
      Result[vCount] := vInfo;
      Inc(vCount);
    end;
    SetLength(Result, vCount);
  finally
    vRoot.Free;
  end;
end;

function sgcTraderBinanceFuturesParsePremiumIndex(const aBody: string;
  const aMarket: TsgcTraderBinanceMarket): TsgcTraderBinanceFuturesMarkPrice;
var
  vRoot: TJSONValue;
  vObject: TJSONObject;
begin
  Result := Default (TsgcTraderBinanceFuturesMarkPrice);
  vRoot := DoParseRoot(aBody, 'premiumIndex');
  try
    vObject := DoObj(vRoot, 'premiumIndex');
    if DoStr(vObject, 'symbol') <> aMarket.NativeSymbol then
      raise EsgcTraderBinance.CreateFmt('premiumIndex: %s expected',
        [aMarket.NativeSymbol]);
    Result.Funding.Symbol := aMarket.Symbol;
    Result.Funding.MarkPrice := DoDouble(vObject, 'markPrice');
    Result.Funding.IndexPrice := DoDouble(vObject, 'indexPrice');
    Result.Funding.Rate := DoDoubleOpt(vObject, 'lastFundingRate');
    Result.Funding.NextTime := DoInt64(vObject, 'nextFundingTime');
    Result.EstimatedSettlePrice := DoDoubleOpt(vObject, 'estimatedSettlePrice');
    DoHasInt64(vObject, 'time', Result.EventTime);
  finally
    vRoot.Free;
  end;
end;

function sgcTraderBinanceFuturesParseTicker24h(const aBody: string;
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
    Result.Symbol := aMarket.Symbol;
    Result.Last := DoDouble(vObject, 'lastPrice');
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

function sgcTraderBinanceFuturesParseAccount(const aBody: string)
  : TArray<TsgcTraderBinanceFuturesAsset>;
var
  vRoot, vItem: TJSONValue;
  vAssets: TJSONArray;
  vObject: TJSONObject;
  vAsset: TsgcTraderBinanceFuturesAsset;
  vCount: Integer;
begin
  Result := nil;
  vRoot := DoParseRoot(aBody, 'account');
  try
    vAssets := DoArr(DoObj(vRoot, 'account').GetValue('assets'),
      'account assets');
    SetLength(Result, vAssets.Count);
    vCount := 0;
    for vItem in vAssets do
    begin
      vObject := DoObj(vItem, 'asset');
      vAsset.Asset := DoStr(vObject, 'asset');
      vAsset.WalletBalance := DoDec(vObject, 'walletBalance');
      vAsset.UnrealizedProfit := DoDecOpt(vObject, 'unrealizedProfit');
      vAsset.MarginBalance := DoDecOpt(vObject, 'marginBalance');
      vAsset.CrossWalletBalance := DoDecOpt(vObject, 'crossWalletBalance');
      vAsset.AvailableBalance := DoDec(vObject, 'availableBalance');
      vAsset.MaxWithdrawAmount := DoDecOpt(vObject, 'maxWithdrawAmount');
      DoHasInt64(vObject, 'updateTime', vAsset.UpdateTime);
      if vAsset.WalletBalance.IsZero and vAsset.AvailableBalance.IsZero then
        Continue;
      Result[vCount] := vAsset;
      Inc(vCount);
    end;
    SetLength(Result, vCount);
  finally
    vRoot.Free;
  end;
end;

function sgcTraderBinanceFuturesToBalance(const aAsset
  : TsgcTraderBinanceFuturesAsset): TsgcTraderBalance;
begin
  Result.Asset := aAsset.Asset;
  Result.Free := aAsset.AvailableBalance;
  if aAsset.WalletBalance > aAsset.AvailableBalance then
    Result.Locked := aAsset.WalletBalance - aAsset.AvailableBalance
  else
    Result.Locked := TsgcTraderDecimal.Zero;
end;

function sgcTraderBinanceFuturesParsePositionRisk(const aBody,
  aBrokerId: string; aInstruments: TsgcTraderInstruments)
  : TArray<TsgcTraderBinanceFuturesPosition>;
var
  vRoot, vItem: TJSONValue;
  vRows: TJSONArray;
  vObject: TJSONObject;
  vPosition: TsgcTraderBinanceFuturesPosition;
  vWallet: TsgcTraderDecimal;
  vText: string;
  vCount: Integer;
begin
  Result := nil;
  vRoot := DoParseRoot(aBody, 'positionRisk');
  try
    vRows := DoArr(vRoot, 'positionRisk');
    SetLength(Result, vRows.Count);
    vCount := 0;
    for vItem in vRows do
    begin
      vObject := DoObj(vItem, 'position');
      vPosition := Default (TsgcTraderBinanceFuturesPosition);
      vPosition.NativeSymbol := DoStr(vObject, 'symbol');
      vPosition.Position.Symbol := DoUnifiedSymbol(aBrokerId, aInstruments,
        vPosition.NativeSymbol);
      if not sgcTraderBinanceToPositionSide(DoStrOpt(vObject, 'positionSide',
        'BOTH'), vPosition.PositionSide) then
        raise EsgcTraderBinance.Create('position: invalid positionSide');
      vPosition.Position.Qty := DoDec(vObject, 'positionAmt');
      vPosition.Position.EntryPrice := DoDecOpt(vObject, 'entryPrice');
      vPosition.Position.MarkPrice := DoDecOpt(vObject, 'markPrice');
      vPosition.Position.LiquidationPrice :=
        DoDecOpt(vObject, 'liquidationPrice');
      vPosition.Position.UnrealizedPnL :=
        DoDoubleOpt(vObject, 'unRealizedProfit');
      vPosition.MaintMargin := DoDoubleOpt(vObject, 'maintMargin');
      vWallet := DoDecOpt(vObject, 'isolatedWallet');
      // ... v2 sends marginType and leverage, v3 moved them to symbolConfig
      vText := DoStrOpt(vObject, 'marginType', '');
      if vText = '' then
      begin
        if vWallet.IsZero then
          vPosition.Position.MarginMode := tmmCross
        else
          vPosition.Position.MarginMode := tmmIsolated;
      end
      else if not DoMarginMode(vText, vPosition.Position.MarginMode) then
        raise EsgcTraderBinance.Create('position: invalid marginType');
      vPosition.Position.Leverage :=
        StrToIntDef(DoStrOpt(vObject, 'leverage', '0'), 0);
      if vPosition.Position.MarginMode = tmmIsolated then
        vPosition.Position.Margin := vWallet.ToDouble
      else
        vPosition.Position.Margin := DoDoubleOpt(vObject, 'initialMargin');
      DoHasInt64(vObject, 'updateTime', vPosition.Position.UpdateTime);
      Result[vCount] := vPosition;
      Inc(vCount);
    end;
    SetLength(Result, vCount);
  finally
    vRoot.Free;
  end;
end;

function DoSymbolConfigOf(aObject: TJSONObject)
  : TsgcTraderBinanceFuturesSymbolConfig;
begin
  Result := Default (TsgcTraderBinanceFuturesSymbolConfig);
  Result.NativeSymbol := DoStr(aObject, 'symbol');
  Result.Leverage := DoInt64(aObject, 'leverage');
  Result.MaxNotional := DoDecOpt(aObject, 'maxNotionalValue');
end;

function sgcTraderBinanceFuturesParseSymbolConfig(const aBody: string)
  : TArray<TsgcTraderBinanceFuturesSymbolConfig>;
var
  vRoot: TJSONValue;
  vRows: TJSONArray;
  vObject: TJSONObject;
  i: Integer;
begin
  Result := nil;
  vRoot := DoParseRoot(aBody, 'symbolConfig');
  try
    vRows := DoArr(vRoot, 'symbolConfig');
    SetLength(Result, vRows.Count);
    for i := 0 to vRows.Count - 1 do
    begin
      vObject := DoObj(vRows.Items[i], 'symbolConfig item');
      Result[i] := DoSymbolConfigOf(vObject);
      if not DoMarginMode(DoStr(vObject, 'marginType'), Result[i].MarginMode)
      then
        raise EsgcTraderBinance.Create('symbolConfig: invalid marginType');
    end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderBinanceFuturesParseLeverage(const aBody: string)
  : TsgcTraderBinanceFuturesSymbolConfig;
var
  vRoot: TJSONValue;
begin
  vRoot := DoParseRoot(aBody, 'leverage');
  try
    Result := DoSymbolConfigOf(DoObj(vRoot, 'leverage'));
  finally
    vRoot.Free;
  end;
end;

procedure sgcTraderBinanceFuturesApplySymbolConfig(var aPositions
  : TArray<TsgcTraderBinanceFuturesPosition>;
  const aConfigs: TArray<TsgcTraderBinanceFuturesSymbolConfig>);
var
  i, j: Integer;
begin
  for i := 0 to High(aPositions) do
    for j := 0 to High(aConfigs) do
      if aConfigs[j].NativeSymbol = aPositions[i].NativeSymbol then
      begin
        aPositions[i].Position.Leverage := aConfigs[j].Leverage;
        aPositions[i].Position.MarginMode := aConfigs[j].MarginMode;
        Break;
      end;
end;

function DoOrderOf(aObject: TJSONObject; const aBrokerId: string;
  aInstruments: TsgcTraderInstruments;
  var aUnknown: TsgcTraderBinanceUnknownSet): TsgcTraderBinanceFuturesOrder;
var
  vInstrument: TsgcTraderInstrument;
  vNative: string;
  vTime: Int64;
begin
  Result := Default (TsgcTraderBinanceFuturesOrder);
  vNative := DoStr(aObject, 'symbol');
  if not DoTryInstrument(aBrokerId, aInstruments, vNative, vInstrument) then
    raise EsgcTraderBinance.CreateFmt('unknown symbol %s', [vNative]);
  Result.Order.Symbol := vInstrument.Symbol.ToString;
  Result.Order.ExchangeOrderId := IntToStr(DoInt64(aObject, 'orderId'));
  Result.Order.ClientOrderId := DoStr(aObject, 'clientOrderId');
  if not sgcTraderBinanceToSide(DoStr(aObject, 'side'), Result.Order.Side) then
    raise EsgcTraderBinance.Create('order: invalid side');
  if not sgcTraderBinanceFuturesToOrderType(DoStr(aObject, 'type'),
    Result.Order.OrderType) then
    Include(aUnknown, bukOrderType);
  if not sgcTraderBinanceToTimeInForce(DoStrOpt(aObject, 'timeInForce', 'GTC'),
    Result.Order.TimeInForce) then
    Include(aUnknown, bukTimeInForce);
  if not sgcTraderBinanceToOrderStatus(DoStr(aObject, 'status'),
    Result.Order.Status) then
    Include(aUnknown, bukStatus);
  if not sgcTraderBinanceToPositionSide(DoStrOpt(aObject, 'positionSide',
    'BOTH'), Result.PositionSide) then
    raise EsgcTraderBinance.Create('order: invalid positionSide');
  Result.Order.Price := DoOnGrid(DoDec(aObject, 'price'),
    vInstrument.PriceTick, 'price');
  Result.Order.StopPrice := DoOnGrid(DoDecOpt(aObject, 'stopPrice'),
    vInstrument.PriceTick, 'stopPrice');
  Result.Order.Qty := DoOnGrid(DoDec(aObject, 'origQty'), vInstrument.LotStep,
    'origQty');
  Result.Order.FilledQty := DoOnGrid(DoDec(aObject, 'executedQty'),
    vInstrument.LotStep, 'executedQty');
  // ... the average fill price is exact but not on the tick grid
  Result.Order.AvgFillPrice := DoDecOpt(aObject, 'avgPrice');
  Result.Order.ReduceOnly := DoBoolOpt(aObject, 'reduceOnly');
  Result.ClosePosition := DoBoolOpt(aObject, 'closePosition');
  DoHasInt64(aObject, 'updateTime', vTime);
  Result.Order.UpdateTime := vTime;
  // ... "time" is in the query answers only
  if not DoHasInt64(aObject, 'time', vTime) then
    vTime := Result.Order.UpdateTime;
  Result.Order.CreateTime := vTime;
end;

function sgcTraderBinanceFuturesParseOrder(const aBody, aBrokerId: string;
  aInstruments: TsgcTraderInstruments;
  var aUnknown: TsgcTraderBinanceUnknownSet): TsgcTraderBinanceFuturesOrder;
var
  vRoot: TJSONValue;
begin
  vRoot := DoParseRoot(aBody, 'order');
  try
    Result := DoOrderOf(DoObj(vRoot, 'order'), aBrokerId, aInstruments,
      aUnknown);
  finally
    vRoot.Free;
  end;
end;

function sgcTraderBinanceFuturesParseOpenOrders(const aBody, aBrokerId: string;
  aInstruments: TsgcTraderInstruments;
  var aUnknown: TsgcTraderBinanceUnknownSet)
  : TArray<TsgcTraderBinanceFuturesOrder>;
var
  vRoot: TJSONValue;
  vRows: TJSONArray;
  i: Integer;
begin
  Result := nil;
  vRoot := DoParseRoot(aBody, 'openOrders');
  try
    vRows := DoArr(vRoot, 'openOrders');
    SetLength(Result, vRows.Count);
    for i := 0 to vRows.Count - 1 do
      Result[i] := DoOrderOf(DoObj(vRows.Items[i], 'openOrders item'),
        aBrokerId, aInstruments, aUnknown);
  finally
    vRoot.Free;
  end;
end;

function sgcTraderBinanceFuturesParseUserTrades(const aBody, aBrokerId: string;
  aInstruments: TsgcTraderInstruments): TArray<TsgcTraderFill>;
var
  vRoot: TJSONValue;
  vRows: TJSONArray;
  vObject: TJSONObject;
  vInstrument: TsgcTraderInstrument;
  vNative: string;
  i: Integer;
begin
  Result := nil;
  vRoot := DoParseRoot(aBody, 'userTrades');
  try
    vRows := DoArr(vRoot, 'userTrades');
    SetLength(Result, vRows.Count);
    for i := 0 to vRows.Count - 1 do
    begin
      vObject := DoObj(vRows.Items[i], 'userTrades item');
      vNative := DoStr(vObject, 'symbol');
      if not DoTryInstrument(aBrokerId, aInstruments, vNative, vInstrument) then
        raise EsgcTraderBinance.CreateFmt('unknown symbol %s', [vNative]);
      Result[i].TradeId := IntToStr(DoInt64(vObject, 'id'));
      Result[i].ExchangeOrderId := IntToStr(DoInt64(vObject, 'orderId'));
      Result[i].ClientOrderId := '';
      Result[i].Symbol := vInstrument.Symbol.ToString;
      if not sgcTraderBinanceToSide(DoStr(vObject, 'side'), Result[i].Side) then
        raise EsgcTraderBinance.Create('userTrades: invalid side');
      Result[i].Price := DoOnGrid(DoDec(vObject, 'price'),
        vInstrument.PriceTick, 'price');
      Result[i].Qty := DoOnGrid(DoDec(vObject, 'qty'),
        vInstrument.LotStep, 'qty');
      Result[i].Fee := DoDecOpt(vObject, 'commission');
      Result[i].FeeAsset := DoStrOpt(vObject, 'commissionAsset', '');
      Result[i].IsMaker := DoBoolOpt(vObject, 'maker');
      Result[i].Time := DoInt64(vObject, 'time');
    end;
  finally
    vRoot.Free;
  end;
end;

{ ------------------------------------------------------------------------
  WebSocket scanner helpers (no allocation unless stated)
  ------------------------------------------------------------------------ }

{ the members of one object go to aField; a "data" or "event" object of the
  root is scanned with the same handler }
function DoScanObject(var aScan: TsgcTraderJSONScan; aField: TsgcFuturesField;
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
    if aUnwrap and (vKey.Match('data') or vKey.Match('event')) then
      vOK := DoScanObject(aScan, aField, aContext, False)
    else
      vOK := aField(aScan, vKey, aContext);
    if not vOK then
      Exit;
  until False;
  Result := True;
end;

function DoScanMessage(const aText: string; aField: TsgcFuturesField;
  aContext: Pointer): Boolean;
var
  vScan: TsgcTraderJSONScan;
begin
  vScan.Init(aText);
  Result := DoScanObject(vScan, aField, aContext, True) and vScan.Finish;
end;

function DoReadEvent(var aScan: TsgcTraderJSONScan;
  aEvent: TsgcTraderBinanceFuturesEvent): Boolean;
var
  vText: TsgcTraderJSONScanRange;
begin
  Result := aScan.ReadString(vText) and vText.Match(CS_FUTURES_EVENT[aEvent]);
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

{ allocates }
function DoReadString(var aScan: TsgcTraderJSONScan;
  out aValue: string): Boolean;
var
  vText: TsgcTraderJSONScanRange;
begin
  Result := aScan.ReadString(vText);
  if Result then
    aValue := vText.ToString
  else
    aValue := '';
end;

{ a number or a numeric string ("E" of listenKeyExpired); any other value
  is skipped and aValue is unchanged }
function DoReadInt64Loose(var aScan: TsgcTraderJSONScan;
  var aValue: Int64): Boolean;
var
  vSave: TsgcTraderJSONScan;
  vText: TsgcTraderJSONScanRange;
  vValue: Int64;
begin
  vSave := aScan;
  if aScan.ReadInt64(vValue) then
  begin
    aValue := vValue;
    Exit(True);
  end;
  aScan := vSave;
  if aScan.ReadString(vText) then
  begin
    if vText.TryToInt64(vValue) then
      aValue := vValue;
    Exit(True);
  end;
  aScan := vSave;
  Result := aScan.SkipValue;
end;

{ ------------------------------------------------------------------------
  route
  ------------------------------------------------------------------------ }

const
  cRouteE = $01;
  cRouteS = $02;
  cRouteError = $04;
  cRouteCode = $08;
  cRouteMsg = $10;
  cRouteResult = $20;
  cRouteId = $40;

function DoRouteSymbol(var aScan: TsgcTraderJSONScan;
  var aRoute: TsgcTraderBinanceFuturesRoute): Boolean;
var
  vText: TsgcTraderJSONScanRange;
begin
  Result := aScan.ReadString(vText) and vText.Unescape(@aRoute.SymbolChars[0],
    CS_SGCTRADER_BINANCE_SYMBOL_MAX, aRoute.SymbolLen);
  if not Result then
    aRoute.SymbolLen := 0;
end;

{ the "o" member: an order object (ORDER_TRADE_UPDATE, forceOrder) gives
  the symbol, any other value (the open price of 24hrTicker) is skipped }
function DoRouteOrder(var aScan: TsgcTraderJSONScan;
  var aRoute: TsgcTraderBinanceFuturesRoute; var aSeen: Cardinal): Boolean;
var
  vSave: TsgcTraderJSONScan;
  vKey: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
begin
  vSave := aScan;
  if not aScan.BeginObject then
  begin
    aScan := vSave;
    Exit(aScan.SkipValue);
  end;
  Result := False;
  vFirst := True;
  repeat
    case aScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if DoKeyIs(vKey, 's') and not DoHas(aSeen, cRouteS) then
    begin
      aSeen := aSeen or cRouteS;
      vOK := DoRouteSymbol(aScan, aRoute);
    end
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := True;
end;

function DoRouteObject(var aScan: TsgcTraderJSONScan;
  var aRoute: TsgcTraderBinanceFuturesRoute; var aSeen: Cardinal;
  aRoot: Boolean): Boolean;
var
  vKey, vText: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
  vEvent: TsgcTraderBinanceFuturesEvent;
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
              for vEvent := Succ(bfeUnknown) to bfeTradeLite do
                if vText.Match(CS_FUTURES_EVENT[vEvent]) then
                begin
                  aRoute.Event := vEvent;
                  Break;
                end;
          end;
        'E':
          vOK := DoReadInt64Loose(aScan, aRoute.EventTime);
        'T':
          vOK := DoReadInt64Loose(aScan, aRoute.Time);
        's':
          begin
            // ... a root "s" wins over the "o"."s" of an order event
            aSeen := aSeen or cRouteS;
            vOK := DoRouteSymbol(aScan, aRoute);
          end;
        'o':
          vOK := DoRouteOrder(aScan, aRoute, aSeen);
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

function sgcTraderBinanceFuturesRoute(const aText: string;
  out aRoute: TsgcTraderBinanceFuturesRoute): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vSeen: Cardinal;
begin
  aRoute.Event := bfeUnknown;
  aRoute.EventTime := 0;
  aRoute.Time := 0;
  aRoute.SymbolLen := 0;
  vSeen := 0;
  vScan.Init(aText);
  Result := DoRouteObject(vScan, aRoute, vSeen, True) and vScan.Finish;
  if not Result then
  begin
    aRoute.Event := bfeUnknown;
    Exit;
  end;
  if DoHas(vSeen, cRouteError) or DoHas(vSeen, cRouteCode or cRouteMsg) then
    aRoute.Event := bfeError
  else if (aRoute.Event = bfeUnknown) and not DoHas(vSeen, cRouteE) and
    (DoHas(vSeen, cRouteId) or DoHas(vSeen, cRouteResult)) then
    aRoute.Event := bfeResponse;
end;

{ ------------------------------------------------------------------------
  market data
  ------------------------------------------------------------------------ }

{ levels [["price","qty"],...] as ticks and lots; the array grows past its
  capacity }
function DoReadLevels(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderBinanceMarket;
  var aLevels: TArray<TsgcTraderBookLevel>; out aCount: Integer): Boolean;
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
      SetLength(aLevels, 2 * aCount + 16);
    if not aScan.BeginArray then
      Exit;
    vField := True;
    if (aScan.NextElement(vField) <> jssItem) or not aScan.ReadText(vText) or
      not vText.TryToTicks(aMarket.Price, aLevels[aCount].PriceTicks) then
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

function DoDepthField(var aScan: TsgcTraderJSONScan;
  const aKey: TsgcTraderJSONScanRange; aContext: Pointer): Boolean;
var
  vCtx: PsgcFuturesContext;
  vUpdate: PsgcTraderBinanceFuturesDepthUpdate;
begin
  vCtx := aContext;
  vUpdate := vCtx.Target;
  if aKey.Len = 1 then
    case aKey.Text[0] of
      'e':
        Result := DoMark(vCtx.Seen, $001) and
          DoReadEvent(aScan, bfeDepthUpdate);
      'E':
        Result := DoMark(vCtx.Seen, $002) and
          aScan.ReadInt64(vUpdate.EventTime);
      's':
        Result := DoMark(vCtx.Seen, $004) and DoReadSymbol(aScan, vCtx.Market);
      'U':
        Result := DoMark(vCtx.Seen, $008) and
          aScan.ReadInt64(vUpdate.FirstUpdateId);
      'u':
        Result := DoMark(vCtx.Seen, $010) and
          aScan.ReadInt64(vUpdate.FinalUpdateId);
      'b':
        Result := DoMark(vCtx.Seen, $020) and DoReadLevels(aScan, vCtx.Market^,
          vUpdate.Bids, vUpdate.BidCount);
      'a':
        Result := DoMark(vCtx.Seen, $040) and DoReadLevels(aScan, vCtx.Market^,
          vUpdate.Asks, vUpdate.AskCount);
      'T':
        Result := DoMark(vCtx.Seen, $100) and
          aScan.ReadInt64(vUpdate.TransactTime);
    else
      Result := aScan.SkipValue;
    end
  else if aKey.Match('pu') then
    Result := DoMark(vCtx.Seen, $080) and
      aScan.ReadInt64(vUpdate.PrevFinalUpdateId)
  else
    Result := aScan.SkipValue;
end;

function sgcTraderBinanceFuturesParseDepthUpdate(const aText: string;
  const aMarket: TsgcTraderBinanceMarket;
  var aUpdate: TsgcTraderBinanceFuturesDepthUpdate): Boolean;
var
  vCtx: TsgcFuturesContext;
begin
  aUpdate.EventTime := 0;
  aUpdate.TransactTime := 0;
  aUpdate.FirstUpdateId := 0;
  aUpdate.FinalUpdateId := 0;
  aUpdate.PrevFinalUpdateId := 0;
  aUpdate.BidCount := 0;
  aUpdate.AskCount := 0;
  vCtx.Market := @aMarket;
  vCtx.Seen := 0;
  vCtx.Target := @aUpdate;
  // ... "T" is optional, everything else (pu included) is required
  Result := DoScanMessage(aText, DoDepthField, @vCtx) and
    DoHas(vCtx.Seen, $0FF);
  if not Result then
  begin
    aUpdate.BidCount := 0;
    aUpdate.AskCount := 0;
  end;
end;

function DoMarkField(var aScan: TsgcTraderJSONScan;
  const aKey: TsgcTraderJSONScanRange; aContext: Pointer): Boolean;
var
  vCtx: PsgcFuturesContext;
  vMark: PsgcTraderBinanceFuturesMarkPrice;
begin
  vCtx := aContext;
  vMark := vCtx.Target;
  if aKey.Len <> 1 then
    Exit(aScan.SkipValue);
  case aKey.Text[0] of
    'e':
      Result := DoMark(vCtx.Seen, $01) and DoReadEvent(aScan, bfeMarkPrice);
    'E':
      Result := DoMark(vCtx.Seen, $02) and aScan.ReadInt64(vMark.EventTime);
    's':
      Result := DoMark(vCtx.Seen, $04) and DoReadSymbol(aScan, vCtx.Market);
    'p':
      Result := DoMark(vCtx.Seen, $08) and
        DoReadDouble(aScan, vMark.Funding.MarkPrice);
    'i':
      Result := DoMark(vCtx.Seen, $10) and
        DoReadDouble(aScan, vMark.Funding.IndexPrice);
    'r':
      Result := DoMark(vCtx.Seen, $20) and
        DoReadDouble(aScan, vMark.Funding.Rate);
    'T':
      Result := DoMark(vCtx.Seen, $40) and
        aScan.ReadInt64(vMark.Funding.NextTime);
    'P':
      Result := DoMark(vCtx.Seen, $80) and
        DoReadDouble(aScan, vMark.EstimatedSettlePrice);
  else
    Result := aScan.SkipValue;
  end;
end;

function sgcTraderBinanceFuturesParseMarkPrice(const aText: string;
  const aMarket: TsgcTraderBinanceMarket;
  var aMark: TsgcTraderBinanceFuturesMarkPrice): Boolean;
var
  vCtx: TsgcFuturesContext;
begin
  // ... the symbol is shared with the market (reference count, no copy)
  aMark.Funding.Symbol := aMarket.Symbol;
  aMark.EventTime := 0;
  aMark.EstimatedSettlePrice := 0;
  vCtx.Market := @aMarket;
  vCtx.Seen := 0;
  vCtx.Target := @aMark;
  // ... "P" (estimated settle price) is optional
  Result := DoScanMessage(aText, DoMarkField, @vCtx) and DoHas(vCtx.Seen, $7F);
end;

function DoTickerField(var aScan: TsgcTraderJSONScan;
  const aKey: TsgcTraderJSONScanRange; aContext: Pointer): Boolean;
var
  vCtx: PsgcFuturesContext;
  vTicker: PsgcTraderTicker;
begin
  vCtx := aContext;
  vTicker := vCtx.Target;
  if aKey.Len <> 1 then
    Exit(aScan.SkipValue);
  case aKey.Text[0] of
    'e':
      Result := DoMark(vCtx.Seen, $001) and DoReadEvent(aScan, bfeTicker24h);
    'E':
      Result := DoMark(vCtx.Seen, $002) and aScan.SkipValue;
    's':
      Result := DoMark(vCtx.Seen, $004) and DoReadSymbol(aScan, vCtx.Market);
    'c':
      Result := DoMark(vCtx.Seen, $008) and DoReadDouble(aScan, vTicker.Last);
    'h':
      Result := DoMark(vCtx.Seen, $010) and
        DoReadDouble(aScan, vTicker.High24h);
    'l':
      Result := DoMark(vCtx.Seen, $020) and DoReadDouble(aScan, vTicker.Low24h);
    'v':
      Result := DoMark(vCtx.Seen, $040) and
        DoReadDouble(aScan, vTicker.Volume24h);
    'q':
      Result := DoMark(vCtx.Seen, $080) and
        DoReadDouble(aScan, vTicker.QuoteVolume24h);
    'P':
      Result := DoMark(vCtx.Seen, $100) and
        DoReadDouble(aScan, vTicker.Change24hPct);
    'C':
      Result := DoMark(vCtx.Seen, $200) and aScan.ReadInt64(vTicker.Time);
  else
    Result := aScan.SkipValue;
  end;
end;

function sgcTraderBinanceFuturesParseTicker(const aText: string;
  const aMarket: TsgcTraderBinanceMarket;
  var aTicker: TsgcTraderTicker): Boolean;
var
  vCtx: TsgcFuturesContext;
begin
  aTicker.Symbol := aMarket.Symbol;
  vCtx.Market := @aMarket;
  vCtx.Seen := 0;
  vCtx.Target := @aTicker;
  // ... "E" is optional
  Result := DoScanMessage(aText, DoTickerField, @vCtx) and
    DoHas(vCtx.Seen, $3FD);
end;

{ ------------------------------------------------------------------------
  user data
  ------------------------------------------------------------------------ }

const
  cOrdSymbol = $000001;
  cOrdClientId = $000002;
  cOrdSide = $000004;
  cOrdType = $000008;
  cOrdTif = $000010;
  cOrdQty = $000020;
  cOrdPrice = $000040;
  cOrdAvg = $000080;
  cOrdStop = $000100;
  cOrdExecType = $000200;
  cOrdStatus = $000400;
  cOrdOrderId = $000800;
  cOrdLastQty = $001000;
  cOrdCumQty = $002000;
  cOrdLastPrice = $004000;
  cOrdFeeAsset = $008000;
  cOrdFee = $010000;
  cOrdTime = $020000;
  cOrdTradeId = $040000;
  cOrdMaker = $080000;
  cOrdReduceOnly = $100000;
  cOrdPositionSide = $200000;
  cOrdClosePosition = $400000;
  cOrdRealized = $800000;
  cOrdRequired = cOrdSymbol or cOrdClientId or cOrdSide or cOrdType or
    cOrdTif or cOrdQty or cOrdPrice or cOrdExecType or cOrdStatus or
    cOrdOrderId or cOrdLastQty or cOrdCumQty or cOrdLastPrice or cOrdTime;

function DoOrderBodyShort(var aScan: TsgcTraderJSONScan; aKey: Char;
  aCtx: PsgcFuturesContext; aReport: PsgcTraderBinanceFuturesExecution)
  : Boolean;
var
  vText: TsgcTraderJSONScanRange;
  vMarket: PsgcTraderBinanceMarket;
begin
  vMarket := aCtx.Market;
  case aKey of
    's':
      Result := DoMark(aCtx.Body, cOrdSymbol) and DoReadSymbol(aScan, vMarket);
    'c':
      Result := DoMark(aCtx.Body, cOrdClientId) and
        DoReadString(aScan, aReport.Order.ClientOrderId);
    'S':
      Result := DoMark(aCtx.Body, cOrdSide) and aScan.ReadString(vText) and
        sgcTraderBinanceToSide(vText, aReport.Order.Side);
    'o':
      begin
        Result := DoMark(aCtx.Body, cOrdType) and aScan.ReadString(vText);
        if Result and not sgcTraderBinanceFuturesToOrderType(vText,
          aReport.Order.OrderType) then
          Include(aReport.Unknown, bukOrderType);
      end;
    'f':
      begin
        Result := DoMark(aCtx.Body, cOrdTif) and aScan.ReadString(vText);
        if Result and not sgcTraderBinanceToTimeInForce(vText,
          aReport.Order.TimeInForce) then
          Include(aReport.Unknown, bukTimeInForce);
      end;
    'q':
      Result := DoMark(aCtx.Body, cOrdQty) and
        DoReadGridDecimal(aScan, vMarket.Qty, vMarket.LotStep,
        aReport.Order.Qty);
    'p':
      Result := DoMark(aCtx.Body, cOrdPrice) and
        DoReadGridDecimal(aScan, vMarket.Price, vMarket.PriceTick,
        aReport.Order.Price);
    'x':
      begin
        Result := DoMark(aCtx.Body, cOrdExecType) and aScan.ReadString(vText);
        if Result then
        begin
          if vText.Match(CS_EXEC_CALCULATED) then
          begin
            aReport.ExecType := bxtTrade;
            aReport.Liquidation := True;
          end
          else if not sgcTraderBinanceToExecType(vText, aReport.ExecType) then
            Include(aReport.Unknown, bukExecType);
        end;
      end;
    'X':
      begin
        Result := DoMark(aCtx.Body, cOrdStatus) and aScan.ReadString(vText);
        if Result and not sgcTraderBinanceToOrderStatus(vText,
          aReport.Order.Status) then
          Include(aReport.Unknown, bukStatus);
      end;
    'i':
      Result := DoMark(aCtx.Body, cOrdOrderId) and
        aScan.ReadInt64(aCtx.OrderId);
    'l':
      Result := DoMark(aCtx.Body, cOrdLastQty) and
        DoReadGridDecimal(aScan, vMarket.Qty, vMarket.LotStep,
        aReport.Fill.Qty);
    'z':
      Result := DoMark(aCtx.Body, cOrdCumQty) and
        DoReadGridDecimal(aScan, vMarket.Qty, vMarket.LotStep,
        aReport.Order.FilledQty);
    'L':
      Result := DoMark(aCtx.Body, cOrdLastPrice) and
        DoReadGridDecimal(aScan, vMarket.Price, vMarket.PriceTick,
        aReport.Fill.Price);
    'N':
      Result := DoMark(aCtx.Body, cOrdFeeAsset) and
        DoReadStringOrNull(aScan, aReport.Fill.FeeAsset);
    'n':
      Result := DoMark(aCtx.Body, cOrdFee) and
        DoReadDecimal(aScan, aReport.Fill.Fee);
    'T':
      Result := DoMark(aCtx.Body, cOrdTime) and
        aScan.ReadInt64(aReport.Order.UpdateTime);
    't':
      Result := DoMark(aCtx.Body, cOrdTradeId) and
        aScan.ReadInt64(aCtx.TradeId);
    'm':
      Result := DoMark(aCtx.Body, cOrdMaker) and
        aScan.ReadBoolean(aReport.Fill.IsMaker);
    'R':
      Result := DoMark(aCtx.Body, cOrdReduceOnly) and
        aScan.ReadBoolean(aReport.Order.ReduceOnly);
  else
    Result := aScan.SkipValue;
  end;
end;

function DoOrderBodyField(var aScan: TsgcTraderJSONScan;
  const aKey: TsgcTraderJSONScanRange; aContext: Pointer): Boolean;
var
  vCtx: PsgcFuturesContext;
  vReport: PsgcTraderBinanceFuturesExecution;
  vText: TsgcTraderJSONScanRange;
begin
  vCtx := aContext;
  vReport := vCtx.Target;
  if aKey.Len = 1 then
    Result := DoOrderBodyShort(aScan, aKey.Text[0], vCtx, vReport)
  else if aKey.Match('ap') then
    // ... the average price is exact but not on the tick grid
    Result := DoMark(vCtx.Body, cOrdAvg) and
      DoReadDecimal(aScan, vReport.Order.AvgFillPrice)
  else if aKey.Match('sp') then
    Result := DoMark(vCtx.Body, cOrdStop) and
      DoReadGridDecimal(aScan, vCtx.Market.Price, vCtx.Market.PriceTick,
      vReport.Order.StopPrice)
  else if aKey.Match('ps') then
    Result := DoMark(vCtx.Body, cOrdPositionSide) and aScan.ReadString(vText)
      and sgcTraderBinanceToPositionSide(vText, vReport.PositionSide)
  else if aKey.Match('cp') then
    Result := DoMark(vCtx.Body, cOrdClosePosition) and
      aScan.ReadBoolean(vReport.ClosePosition)
  else if aKey.Match('rp') then
    Result := DoMark(vCtx.Body, cOrdRealized) and
      DoReadDecimal(aScan, vReport.RealizedProfit)
  else
    Result := aScan.SkipValue;
end;

function DoOrderUpdateField(var aScan: TsgcTraderJSONScan;
  const aKey: TsgcTraderJSONScanRange; aContext: Pointer): Boolean;
var
  vCtx: PsgcFuturesContext;
  vReport: PsgcTraderBinanceFuturesExecution;
begin
  vCtx := aContext;
  vReport := vCtx.Target;
  if aKey.Len <> 1 then
    Exit(aScan.SkipValue);
  case aKey.Text[0] of
    'e':
      Result := DoMark(vCtx.Seen, $01) and DoReadEvent(aScan, bfeOrderUpdate);
    'E':
      Result := DoMark(vCtx.Seen, $02) and aScan.ReadInt64(vReport.EventTime);
    'T':
      Result := DoMark(vCtx.Seen, $04) and
        aScan.ReadInt64(vReport.TransactTime);
    'o':
      Result := DoMark(vCtx.Seen, $08) and DoScanObject(aScan, DoOrderBodyField,
        aContext, False);
  else
    Result := aScan.SkipValue;
  end;
end;

function sgcTraderBinanceFuturesParseOrderUpdate(const aText: string;
  const aMarket: TsgcTraderBinanceMarket;
  out aReport: TsgcTraderBinanceFuturesExecution): Boolean;
var
  vCtx: TsgcFuturesContext;
begin
  aReport := Default (TsgcTraderBinanceFuturesExecution);
  aReport.ExecType := bxtUnknown;
  vCtx.Market := @aMarket;
  vCtx.Seen := 0;
  vCtx.Body := 0;
  vCtx.Target := @aReport;
  vCtx.OrderId := 0;
  vCtx.TradeId := 0;
  Result := DoScanMessage(aText, DoOrderUpdateField, @vCtx) and
    DoHas(vCtx.Seen, $0F) and DoHas(vCtx.Body, cOrdRequired);
  if not Result then
    Exit;
  aReport.Order.Symbol := aMarket.Symbol;
  aReport.Order.ExchangeOrderId := IntToStr(vCtx.OrderId);
  aReport.Fill.ExchangeOrderId := aReport.Order.ExchangeOrderId;
  aReport.Fill.ClientOrderId := aReport.Order.ClientOrderId;
  aReport.Fill.Symbol := aReport.Order.Symbol;
  aReport.Fill.Side := aReport.Order.Side;
  aReport.Fill.Time := aReport.Order.UpdateTime;
  if DoHas(vCtx.Body, cOrdTradeId) then
    aReport.Fill.TradeId := IntToStr(vCtx.TradeId);
  aReport.HasFill := (aReport.ExecType = bxtTrade) and
    (aReport.Fill.Qty.Sign > 0);
end;

{ ------------------------------------------------------------------------
  ACCOUNT_UPDATE, MARGIN_CALL (allocate)
  ------------------------------------------------------------------------ }

function DoPositionItemField(var aScan: TsgcTraderJSONScan;
  const aKey: TsgcTraderJSONScanRange; aContext: Pointer): Boolean;
var
  vCtx: PsgcFuturesItemContext;
  vText: TsgcTraderJSONScanRange;
  vMode: string;
begin
  vCtx := aContext;
  if DoKeyIs(aKey, 's') then
    Result := DoMark(vCtx.Seen, $001) and
      DoReadString(aScan, vCtx.Position.NativeSymbol)
  else if aKey.Match('pa') then
    Result := DoMark(vCtx.Seen, $002) and
      DoReadDecimal(aScan, vCtx.Position.Position.Qty)
  else if aKey.Match('ep') then
    Result := DoMark(vCtx.Seen, $004) and
      DoReadDecimal(aScan, vCtx.Position.Position.EntryPrice)
  else if aKey.Match('up') then
    Result := DoMark(vCtx.Seen, $008) and
      DoReadDouble(aScan, vCtx.Position.Position.UnrealizedPnL)
  else if aKey.Match('mt') then
  begin
    Result := DoMark(vCtx.Seen, $010) and DoReadString(aScan, vMode) and
      DoMarginMode(vMode, vCtx.Position.Position.MarginMode);
  end
  else if aKey.Match('iw') then
    Result := DoMark(vCtx.Seen, $020) and
      DoReadDecimal(aScan, vCtx.IsolatedWallet)
  else if aKey.Match('ps') then
    Result := DoMark(vCtx.Seen, $040) and aScan.ReadString(vText) and
      sgcTraderBinanceToPositionSide(vText, vCtx.Position.PositionSide)
  else if aKey.Match('mp') then
    Result := DoMark(vCtx.Seen, $080) and
      DoReadDecimal(aScan, vCtx.Position.Position.MarkPrice)
  else if aKey.Match('mm') then
    Result := DoMark(vCtx.Seen, $100) and
      DoReadDouble(aScan, vCtx.Position.MaintMargin)
  else
    Result := aScan.SkipValue;
end;

{ "P" of ACCOUNT_UPDATE and "p" of MARGIN_CALL; "s" and "pa" are required }
function DoReadPositions(var aScan: TsgcTraderJSONScan;
  out aPositions: TArray<TsgcTraderBinanceFuturesPosition>): Boolean;
var
  vFirst: Boolean;
  vItem: TsgcFuturesItemContext;
  vCount: Integer;
begin
  Result := False;
  aPositions := nil;
  vCount := 0;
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
    vItem := Default (TsgcFuturesItemContext);
    if not DoScanObject(aScan, DoPositionItemField, @vItem, False) or
      not DoHas(vItem.Seen, $003) then
      Exit;
    if vItem.Position.Position.MarginMode = tmmIsolated then
      vItem.Position.Position.Margin := vItem.IsolatedWallet.ToDouble;
    if vCount >= Length(aPositions) then
      SetLength(aPositions, 2 * vCount + 4);
    aPositions[vCount] := vItem.Position;
    Inc(vCount);
  until False;
  SetLength(aPositions, vCount);
  Result := True;
end;

function DoBalanceItemField(var aScan: TsgcTraderJSONScan;
  const aKey: TsgcTraderJSONScanRange; aContext: Pointer): Boolean;
var
  vCtx: PsgcFuturesItemContext;
begin
  vCtx := aContext;
  if DoKeyIs(aKey, 'a') then
    Result := DoMark(vCtx.Seen, $01) and DoReadString(aScan, vCtx.Balance.Asset)
  else if aKey.Match('wb') then
    Result := DoMark(vCtx.Seen, $02) and
      DoReadDecimal(aScan, vCtx.Balance.WalletBalance)
  else if aKey.Match('cw') then
    Result := DoMark(vCtx.Seen, $04) and
      DoReadDecimal(aScan, vCtx.Balance.CrossWalletBalance)
  else if aKey.Match('bc') then
    Result := DoMark(vCtx.Seen, $08) and
      DoReadDecimal(aScan, vCtx.Balance.BalanceChange)
  else
    Result := aScan.SkipValue;
end;

function DoReadBalanceUpdates(var aScan: TsgcTraderJSONScan;
  out aBalances: TArray<TsgcTraderBinanceFuturesBalanceUpdate>): Boolean;
var
  vFirst: Boolean;
  vItem: TsgcFuturesItemContext;
  vCount: Integer;
begin
  Result := False;
  aBalances := nil;
  vCount := 0;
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
    vItem := Default (TsgcFuturesItemContext);
    if not DoScanObject(aScan, DoBalanceItemField, @vItem, False) or
      not DoHas(vItem.Seen, $07) then
      Exit;
    if vCount >= Length(aBalances) then
      SetLength(aBalances, 2 * vCount + 4);
    aBalances[vCount] := vItem.Balance;
    Inc(vCount);
  until False;
  SetLength(aBalances, vCount);
  Result := True;
end;

procedure DoMapSymbols(var aPositions: TArray<TsgcTraderBinanceFuturesPosition>;
  const aBrokerId: string; aInstruments: TsgcTraderInstruments);
var
  i: Integer;
begin
  for i := 0 to High(aPositions) do
    aPositions[i].Position.Symbol := DoUnifiedSymbol(aBrokerId, aInstruments,
      aPositions[i].NativeSymbol);
end;

function DoAccountBodyField(var aScan: TsgcTraderJSONScan;
  const aKey: TsgcTraderJSONScanRange; aContext: Pointer): Boolean;
var
  vCtx: PsgcFuturesContext;
  vUpdate: PsgcTraderBinanceFuturesAccountUpdate;
begin
  vCtx := aContext;
  vUpdate := vCtx.Target;
  if aKey.Len <> 1 then
    Exit(aScan.SkipValue);
  case aKey.Text[0] of
    'm':
      Result := DoMark(vCtx.Body, $01) and DoReadString(aScan, vUpdate.Reason);
    'B':
      Result := DoMark(vCtx.Body, $02) and DoReadBalanceUpdates(aScan,
        vUpdate.Balances);
    'P':
      Result := DoMark(vCtx.Body, $04) and
        DoReadPositions(aScan, vUpdate.Positions);
  else
    Result := aScan.SkipValue;
  end;
end;

function DoAccountUpdateField(var aScan: TsgcTraderJSONScan;
  const aKey: TsgcTraderJSONScanRange; aContext: Pointer): Boolean;
var
  vCtx: PsgcFuturesContext;
  vUpdate: PsgcTraderBinanceFuturesAccountUpdate;
begin
  vCtx := aContext;
  vUpdate := vCtx.Target;
  if aKey.Len <> 1 then
    Exit(aScan.SkipValue);
  case aKey.Text[0] of
    'e':
      Result := DoMark(vCtx.Seen, $01) and DoReadEvent(aScan, bfeAccountUpdate);
    'E':
      Result := DoMark(vCtx.Seen, $02) and aScan.ReadInt64(vUpdate.EventTime);
    'T':
      Result := DoMark(vCtx.Seen, $04) and
        aScan.ReadInt64(vUpdate.TransactTime);
    'a':
      Result := DoMark(vCtx.Seen, $08) and
        DoScanObject(aScan, DoAccountBodyField, aContext, False);
  else
    Result := aScan.SkipValue;
  end;
end;

function sgcTraderBinanceFuturesParseAccountUpdate(const aText,
  aBrokerId: string; aInstruments: TsgcTraderInstruments;
  out aUpdate: TsgcTraderBinanceFuturesAccountUpdate): Boolean;
var
  vCtx: TsgcFuturesContext;
begin
  aUpdate := Default (TsgcTraderBinanceFuturesAccountUpdate);
  vCtx := Default (TsgcFuturesContext);
  vCtx.Target := @aUpdate;
  // ... "B" and "P" are optional (a cross FUNDING_FEE sends no "P")
  Result := DoScanMessage(aText, DoAccountUpdateField, @vCtx) and
    DoHas(vCtx.Seen, $0F) and DoHas(vCtx.Body, $01);
  if Result then
    DoMapSymbols(aUpdate.Positions, aBrokerId, aInstruments)
  else
    aUpdate := Default (TsgcTraderBinanceFuturesAccountUpdate);
end;

function DoMarginCallField(var aScan: TsgcTraderJSONScan;
  const aKey: TsgcTraderJSONScanRange; aContext: Pointer): Boolean;
var
  vCtx: PsgcFuturesContext;
  vCall: PsgcTraderBinanceFuturesMarginCall;
begin
  vCtx := aContext;
  vCall := vCtx.Target;
  if DoKeyIs(aKey, 'e') then
    Result := DoMark(vCtx.Seen, $01) and DoReadEvent(aScan, bfeMarginCall)
  else if DoKeyIs(aKey, 'E') then
    Result := DoMark(vCtx.Seen, $02) and aScan.ReadInt64(vCall.EventTime)
  else if aKey.Match('cw') then
    Result := DoMark(vCtx.Seen, $04) and
      DoReadDecimal(aScan, vCall.CrossWalletBalance)
  else if DoKeyIs(aKey, 'p') then
    Result := DoMark(vCtx.Seen, $08) and DoReadPositions(aScan, vCall.Positions)
  else
    Result := aScan.SkipValue;
end;

function sgcTraderBinanceFuturesParseMarginCall(const aText, aBrokerId: string;
  aInstruments: TsgcTraderInstruments;
  out aCall: TsgcTraderBinanceFuturesMarginCall): Boolean;
var
  vCtx: TsgcFuturesContext;
begin
  aCall := Default (TsgcTraderBinanceFuturesMarginCall);
  vCtx := Default (TsgcFuturesContext);
  vCtx.Target := @aCall;
  // ... "cw" is optional (absent for an isolated margin call)
  Result := DoScanMessage(aText, DoMarginCallField, @vCtx) and
    DoHas(vCtx.Seen, $0B);
  if Result then
    DoMapSymbols(aCall.Positions, aBrokerId, aInstruments)
  else
    aCall := Default (TsgcTraderBinanceFuturesMarginCall);
end;

end.
