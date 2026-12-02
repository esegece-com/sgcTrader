{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Broker_Bybit;

{$I sgcVer.inc}
{ Bybit V5 adapter (TsgcTraderBroker_Bybit, id "bybit"): one adapter for
  the spot and the linear (USDT and USDC perpetual) markets of a unified
  trading account.

  Phase 6.2b is the market data half, which needs no keys:
  - REST (api.bybit.com, through a TsgcHTTP_API_Bybit per REST worker):
  instruments of both categories (GET /v5/market/instruments-info; spot is
  not paginated, linear pages of 1000 follow nextPageCursor), candle
  history (GET /v5/market/kline, at most 1000 per page, newest first: the
  next page ends before the oldest candle). Without keys the instruments
  carry the public default fees of sgcTrader_Bybit_Parse.
  - WebSocket: one TsgcWS_API_Bybit and client per category,
  /v5/public/spot and /v5/public/linear. Topics orderbook.50.<native>
  (depth 50 on both categories, snapshot then deltas, u = 1 is a new
  snapshot; sequence policy bspBybit: a delta whose u is not the previous
  u plus 1 is a gap and DoResyncBook unsubscribes and subscribes the topic
  again, so the venue pushes a new snapshot), publicTrade.<native>,
  tickers.<native> (the linear deltas are merged by the parse unit; the
  linear tickers also carry the mark price and the funding, which go to
  ApplyFunding) and kline.<interval>.<native>.
  - The adapter sends its own subscribe frames, at most 10 args per frame
  (the spot limit; linear has none, one rule for both) and paced by a
  TsgcTraderStreamPacer per connection; the component keeps no
  subscription list (Resubscribe False): every topic is sent again on the
  next up of its connection. The component sends the heartbeat (op ping
  every 20 s, HeartBeat of the client).
  - Session: the public session is live while both public connections are
  up; the first down of either is the public disconnect (the books are
  reset), and when both are up again every topic is sent again on the
  connection that came back and the books of the other one are
  resubscribed for a new snapshot.
  - Doc pages (bybit-exchange.github.io/docs/v5, read 2026-11-26): ws/connect
  (URLs, ping every 20 s, 10 args per spot request, 21000 characters of
  args per connection), websocket/public/orderbook (depths 1, 50, 200,
  1000; u = 1), market/instrument (spot has no pagination, limit 1 to
  1000), market/kline (limit 1 to 1000, end in ms, reverse by startTime).

  Phase 6.2c is the private half (the keys of a unified trading account):
  - SetCredentials; TestNet (api-testnet.bybit.com and
  stream-testnet.bybit.com, set before Start).
  - WebSocket /v5/private: the component sends op auth on connect
  (HMAC-SHA256 of GET/realtime and the expiry); a successful auth answer
  sends the subscribe of order, execution, position and wallet, and their
  subscribe answer is NotifyPrivateReady (the reconcile follows). A refused
  auth is NotifyAuthFailed with the ret_msg. Fills carry execFee as a cost.
  - REST signed by the component (X-BAPI headers, HMAC-SHA256 of timestamp,
  api key, recv window and the query or the body): POST /v5/order/create,
  /v5/order/amend, /v5/order/cancel, /v5/order/cancel-all (one per symbol;
  spot conditional orders need orderFilter StopOrder),
  /v5/position/set-leverage (110043, leverage not modified, is success),
  /v5/account/set-margin-mode (account level on a unified account: the
  request of one symbol sets the mode of the whole account and of every
  stored position); GET /v5/order/realtime then /v5/order/history by
  orderLinkId (query), /v5/order/realtime (spot, linear USDT and USDC),
  /v5/position/list (settleCoin USDT and USDC) and
  /v5/account/wallet-balance (reconcile), /v5/account/fee-rate (fees of a
  subscribed symbol). A refusal is HTTP 200 with a retCode: it raises
  EsgcTraderBybitVenue, a definite answer.
  - Orders go by REST, not by the WebSocket trade endpoint: the component
  has no order entry on a socket (/v5/trade is a connection of its own with
  its own auth) and the REST answer carries the retCode a reject needs.
  - Order kinds: market, limit (GTC, IOC, FOK, PostOnly), stop and take
  profit (market or limit) through triggerPrice: triggerDirection on linear
  (1 rises to it, 2 falls to it), orderFilter StopOrder on spot. A spot
  market order is in base units (marketUnit baseCoin). Reduce only is
  linear only. The orderLinkId is the client order id (1 to 36 letters,
  digits, "-" and "_").
  - Doc pages read 2026-11-26: order/create-order, amend-order,
  cancel-order, cancel-all, open-order, order-list, position,
  position/leverage, account/wallet-balance, account/set-margin-mode,
  ws/connect, guide, error.

  Threads: as the Binance adapters. Socket events only queue (PushInbound
  on the channels below); the sinks, the stream table, the markets and the
  tickers belong to the engine worker. }

interface

uses
  System.SysUtils, System.Classes, System.SyncObjs, System.StrUtils,
  System.Generics.Collections,
  // sgc
  sgcWebSocket_Types, sgcTCP_Classes, sgcWebSocket_Classes,
  sgcWebSocket_Classes_Indy, sgcWebSocket,
  sgcWebSocket_APIs,
  sgcHTTP_API, sgcHTTP_API_Bybit, sgcWebSocket_API_Bybit, sgcTrader_Decimal,
  sgcTrader_Types, sgcTrader_Instruments, sgcTrader_OrderBook,
  sgcTrader_Candles, sgcTrader_RateLimit, sgcTrader_Clock, sgcTrader_Broker,
  sgcTrader_Timeouts,
  sgcTrader_Bybit_Parse;

const
  CS_SGCTRADER_BYBIT_CLIENT_ID_LEN = CS_SGCTRADER_BYBIT_ORDERLINKID_MAX;
  CS_SGCTRADER_BYBIT_BOOK_DEPTH = 50;
  { args of one subscribe frame (ws/connect: 10 for spot) }
  CS_SGCTRADER_BYBIT_WS_BATCH = 10;
  { a local pace of the subscribe frames of one connection: 8 per 1250 ms }
  CS_SGCTRADER_BYBIT_WS_MAX_MESSAGES = 8;
  CS_SGCTRADER_BYBIT_WS_WINDOW_MS = 1250;
  CS_SGCTRADER_BYBIT_KLINE_LIMIT = 1000;
  CS_SGCTRADER_BYBIT_INSTRUMENTS_LIMIT = 1000;
  { a local limit of the REST requests (bucket "rest") }
  CS_SGCTRADER_BYBIT_BUCKET_REST = 'rest';
  CS_SGCTRADER_BYBIT_REST_PER_WINDOW = 100;
  CS_SGCTRADER_BYBIT_REST_WINDOW_MS = 5000;
  CS_SGCTRADER_BYBIT_RECONNECT_FIRST_S = 2;
  CS_SGCTRADER_BYBIT_RECONNECT_MAX_S = 60;
  { inbound channels }
  CS_SGCTRADER_BYBIT_CH_SPOT = 'spot';
  CS_SGCTRADER_BYBIT_CH_SPOT_CONN = 'spotconn';
  CS_SGCTRADER_BYBIT_CH_LINEAR = 'linear';
  CS_SGCTRADER_BYBIT_CH_LINEAR_CONN = 'linearconn';
  CS_SGCTRADER_BYBIT_CH_PRIVATE = 'priv';
  CS_SGCTRADER_BYBIT_CH_PRIVATE_CONN = 'privconn';
  { conn items }
  CS_SGCTRADER_BYBIT_CONN_UP = 'up';
  CS_SGCTRADER_BYBIT_CONN_DOWN = 'down';
  CS_SGCTRADER_BYBIT_CONN_ERROR = 'error ';
  { a graceful close of the peer: a disconnect, its down item follows }
  CS_SGCTRADER_BYBIT_CONN_CLOSED = 'closed ';
  { a local limit of the order requests (bucket "orders") }
  CS_SGCTRADER_BYBIT_BUCKET_ORDERS = 'orders';
  CS_SGCTRADER_BYBIT_ORDERS_PER_WINDOW = 10;
  CS_SGCTRADER_BYBIT_ORDERS_WINDOW_MS = 1000;
  { page sizes of /v5/order/realtime (50 at most) and /v5/position/list
    (200 at most), and the pages read }
  CS_SGCTRADER_BYBIT_ORDER_PAGE = 50;
  CS_SGCTRADER_BYBIT_POSITION_PAGE = 200;
  CS_SGCTRADER_BYBIT_MAX_PAGES = 20;
  { execution/list: the largest page }
  CS_SGCTRADER_BYBIT_EXEC_PAGE = 100;
  { set-leverage: "Set leverage has not been modified." }
  CS_SGCTRADER_BYBIT_NO_LEVERAGE_CHANGE = 110043;

type
  TsgcTraderBybitEndpoint = (bepSpot, bepLinear, bepPrivate);

  { a refusal of the venue: HTTP 200 with a retCode other than 0 }
  EsgcTraderBybitVenue = class(EsgcTraderBroker)
  private
    FError: TsgcTraderBybitError;
  public
    constructor Create(const aError: TsgcTraderBybitError);
    property Error: TsgcTraderBybitError read FError;
  end;

  TsgcTraderBroker_Bybit = class(TsgcTraderBroker)
  private type
    TStreamEntry = record
      Symbol: string;
      Stream: TsgcTraderStream;
      Endpoint: TsgcTraderBybitEndpoint;
      Topic: string;
      { the connection holds it (its subscribe frame was sent) }
      Sent: Boolean;
    end;

    { owns one client and its API component; its socket events reach the
      engine only while its generation is the current one of its endpoint
      (events: socket threads; the rest: engine worker or destructor) }
    TSink = class
    private
      FBroker: TsgcTraderBroker_Bybit;
      FWS: TsgcWS_API_Bybit;
      FClient: TsgcWebSocketClient;
      FEndpoint: TsgcTraderBybitEndpoint;
      FGeneration: Integer;
      FConnChannel: string;
      FDataChannel: string;
      function DoCurrent: Boolean;
      procedure DoPush(const aChannel, aRaw: string);
      procedure DoStart;
      procedure DoStop;
      { its stop has completed: no start or stop thread of its client is
        left and the client is closed }
      function DoStopped: Boolean;
      procedure OnConnect(Connection: TsgcWSConnection);
      procedure OnDisconnect(Connection: TsgcWSConnection; Code: Integer);
      procedure OnMessage(Connection: TsgcWSConnection; const Text: string);
      procedure OnError(Connection: TsgcWSConnection; const Error: string);
      procedure OnException(Connection: TsgcWSConnection; E: Exception);
      procedure OnBeforeWatchDog(Sender: TObject; var Handled: Boolean);
    public
      destructor Destroy; override;
    end;
  private
    FSinks: array [TsgcTraderBybitEndpoint] of TSink;
    FRetired: TsgcTraderRetiredSinks;
    FGens: array [TsgcTraderBybitEndpoint] of Integer;
    { engine worker only }
    FUp: array [TsgcTraderBybitEndpoint] of Boolean;
    FPublicLive: Boolean;
    FReqId: Integer;
    { key: endpoint name + "|" + topic }
    FStreams: TDictionary<string, TStreamEntry>;
    FPacers: array [TsgcTraderBybitEndpoint] of TsgcTraderStreamPacer;
    FMarkets: array [TsgcTraderBybitCategory] of TList<TsgcTraderBybitMarket>;
    { the merged tickers by unified symbol }
    FTickers: TDictionary<string, TsgcTraderBybitTicker>;
    FBook: TsgcTraderBybitBookUpdate;
    FTrades: TsgcTraderBybitTrades;
    FKline: TsgcTraderBybitKlineUpdate;
    FCredLock: TCriticalSection;
    FApiKey: string;
    FApiSecret: string;
    FTestNet: Boolean;
    { engine worker only: the private session }
    FPrivateAuthed: Boolean;
    FPrivateReady: Boolean;
    { account fee rates (maker, taker) by category and native symbol; nil
      while loading }
    FFees: TDictionary<string, TArray<TsgcTraderDecimal>>;
    { engine worker only: the applied trades (orderId:execId) and the sum
      of their quantities by orderId }
    FFillIds: TDictionary<string, Boolean>;
    FFillQty: TDictionary<string, TsgcTraderDecimal>;
    function DoWeight: TsgcTraderRateCost;
    function DoOrderWeight: TsgcTraderRateCost;
    { REST worker: a signed request; raises EsgcTraderBybitVenue for a
      retCode other than 0 }
    function DoFetchPrivate(aClient: TObject; const aKey, aMethod, aPath,
      aQuery, aBody: string): string;
    function DoFetchOpenOrders(aClient: TObject;
      aCategory: TsgcTraderBybitCategory; const aSettleCoin: string)
      : TArray<TsgcTraderOrder>;
    function DoFetchPositions(aClient: TObject; const aSettleCoin: string)
      : TArray<TsgcTraderPosition>;
    function DoFetchBalances(aClient: TObject): TArray<TsgcTraderBalance>;
    function DoFetchOrder(aClient: TObject;
      const aInstrument: TsgcTraderInstrument; const aClientOrderId: string;
      out aOrder: TsgcTraderOrder): Boolean;
    { REST worker: one page of /v5/execution/list of an order }
    function DoFetchExecutions(aClient: TObject;
      aCategory: TsgcTraderBybitCategory;
      const aOrderId, aCursor: string): string;
    { engine worker: an execId is applied once, from the push or a page }
    procedure DoApplyFillOnce(const aFill: TsgcTraderFill);
    procedure DoCheckFills(const aOrder: TsgcTraderOrder);
    procedure DoFetchFills(const aOrder: TsgcTraderOrder);
    function DoVenueError(E: Exception;
      out aError: TsgcTraderBybitError): Boolean;
    function DoIsDefinite(E: Exception): Boolean;
    procedure DoPenalize(E: Exception);
    procedure DoOrderError(const aClientOrderId, aSymbol: string; E: Exception);
    procedure DoLoadFees(const aSymbol: string;
      const aInstrument: TsgcTraderInstrument);
    procedure DoApplyAccountFees(var aList: TArray<TsgcTraderInstrument>);
    procedure DoHandlePrivate(const aRaw: string);
    procedure DoHandlePrivateAnswer(const aRaw: string);
    procedure DoPrivateDown(const aReason: string);
    procedure DoCancelAllVenueSend(const aSymbol: string;
      const aIds: TArray<string>; aStopOrders: Boolean);
    procedure DoCancelUnknown(const aClientOrderId, aReason: string);
    procedure DoCancelNotFound(const aClientOrderId, aSymbol: string);
    procedure DoQueryByClientId(const aOrder: TsgcTraderOrder;
      aAfterCancel: Boolean);
    { aSymbol empty: every stored position }
    procedure DoUpdatePositions(const aSymbol: string; aLeverage: Integer;
      aSetMode: Boolean; aMode: TsgcTraderMarginMode);
    function DoFetch(aClient: TObject;
      const aKey, aPath, aParams: string): string;
    function DoErrorText(E: Exception): string;
    function DoRestError(const aWhat, aSymbol: string): TsgcTraderRestError;
    function DoStreamKey(aEndpoint: TsgcTraderBybitEndpoint;
      const aTopic: string): string;
    procedure DoCandlePage(const aSymbol, aNative: string;
      aCategory: TsgcTraderBybitCategory; aInterval: TsgcTraderInterval;
      aEndTime: Int64; aRemaining: Integer);
    function DoCreateSink(aEndpoint: TsgcTraderBybitEndpoint): TSink;
    procedure DoRetire(aEndpoint: TsgcTraderBybitEndpoint);
    procedure DoConnect(aEndpoint: TsgcTraderBybitEndpoint);
    procedure DoSocketPush(const aChannel, aRaw: string; aCritical: Boolean);
    { engine worker }
    procedure DoWriteFrame(aEndpoint: TsgcTraderBybitEndpoint;
      const aOp: string; const aTopics: TArray<string>);
    procedure DoSendPending(aEndpoint: TsgcTraderBybitEndpoint);
    procedure DoResubscribeBooks(aEndpoint: TsgcTraderBybitEndpoint);
    function DoMakePacedSend(aEndpoint: TsgcTraderBybitEndpoint)
      : TsgcTraderStreamSend;
    procedure DoPacedSend(aEndpoint: TsgcTraderBybitEndpoint;
      aSubscribe: Boolean; const aTopics: TArray<string>);
    function DoMarketOf(aCategory: TsgcTraderBybitCategory;
      const aRoute: TsgcTraderBybitRoute;
      out aMarket: TsgcTraderBybitMarket): Boolean;
    procedure DoHandlePublic(aCategory: TsgcTraderBybitCategory;
      const aRaw: string);
    procedure DoHandleConn(aEndpoint: TsgcTraderBybitEndpoint;
      const aRaw: string);
  protected
    procedure DoConnectPublic; override;
    procedure DoConnectPrivate; override;
    function DoDropPrivate: Boolean; override;
    procedure DoDisconnect; override;
    procedure DoTick; override;
    procedure DoSubscribe(const aSymbol: string; aStreams: TsgcTraderStreams;
      aInterval: TsgcTraderInterval); override;
    procedure DoUnsubscribe(const aSymbol: string; aStreams: TsgcTraderStreams;
      aInterval: TsgcTraderInterval); override;
    procedure DoHandleMessage(const aChannel, aRaw: string;
      aRecvMs: Int64); override;
    function DoCreateRestClient: TObject; override;
    procedure DoLoadInstruments; override;
    procedure DoRequestCandles(const aSymbol: string;
      aInterval: TsgcTraderInterval; aEndTime: Int64; aCount: Integer);
      override;
    procedure DoReconcile(aGeneration: Integer); override;
    procedure DoSendOrder(const aOrder: TsgcTraderOrder); override;
    procedure DoSendAmend(const aOrder: TsgcTraderOrder;
      const aNewPrice, aNewQty: TsgcTraderDecimal); override;
    procedure DoSendCancel(const aOrder: TsgcTraderOrder); override;
    function DoSendCancelAll(const aSymbol: string;
      const aOrders: TArray<TsgcTraderOrder>): Boolean; override;
    procedure DoQueryOrder(const aOrder: TsgcTraderOrder); override;
    procedure DoSetLeverage(const aSymbol: string; aLeverage: Integer);
      override;
    procedure DoSetMarginMode(const aSymbol: string;
      aMode: TsgcTraderMarginMode); override;
    procedure DoResyncBook(const aSymbol: string); override;
    function DoDropPublic: Boolean; override;
    function DoPublicKeepAliveMs: Int64; override;
    function DoSequencePolicy(const aSymbol: string)
      : TsgcTraderBookSeqPolicy; override;
  public
    constructor Create(const aBrokerId, aProfile: string;
      const aTimeSource: TsgcTraderTimeSource = nil);
    destructor Destroy; override;
    { HasCredentials is True when both are set; keys never go to a log }
    procedure SetCredentials(const aApiKey, aApiSecret: string);
    function SupportedOrderKinds: TsgcTraderOrderKinds; override;
    { the testnet hosts (REST and WebSocket); set before Start }
    property TestNet: Boolean read FTestNet write FTestNet;
  end;

  { the bodies of the signed POST requests: exact JSON, prices and
    quantities as their exact decimal text; raise EsgcTraderBroker for an
    order or a request Bybit cannot take }
function sgcTraderBybitOrderBody(const aOrder: TsgcTraderOrder;
  const aInstrument: TsgcTraderInstrument): string;
{ a zero aNewPrice or aNewQty keeps that value }
function sgcTraderBybitAmendBody(const aOrder: TsgcTraderOrder;
  const aInstrument: TsgcTraderInstrument;
  const aNewPrice, aNewQty: TsgcTraderDecimal): string;
function sgcTraderBybitCancelBody(const aOrder: TsgcTraderOrder;
  const aInstrument: TsgcTraderInstrument): string;
function sgcTraderBybitCancelAllBody(const aInstrument: TsgcTraderInstrument;
  aStopOrders: Boolean): string;
function sgcTraderBybitLeverageBody(const aInstrument: TsgcTraderInstrument;
  aLeverage: Integer): string;
function sgcTraderBybitMarginModeBody(aMode: TsgcTraderMarginMode): string;
{ result.list of a REST answer as a private topic message of aTopic, every
  item with "category" (REST has it on the result only) so the private
  parsers read it; aCursor is nextPageCursor }
function sgcTraderBybitRestList(const aBody, aTopic, aCategory: string;
  out aCursor: string): string;

{ the topic of a subscription: orderbook.50.<native>, publicTrade.<native>,
  tickers.<native> or kline.<interval>.<native>; raises EsgcTraderBroker for
  an interval Bybit does not offer }
function sgcTraderBybitTopic(const aNativeSymbol: string;
  aStream: TsgcTraderStream; aInterval: TsgcTraderInterval): string;
{ a subscribe or unsubscribe frame: req_id, op and the args }
function sgcTraderBybitFrame(const aReqId, aOp: string;
  const aTopics: TArray<string>): string;
{ configures the client and the Bybit API component of an endpoint as the
  adapter runs them and links them; RawMessages: every frame reaches OnMessage
  of the client as received, otherwise the component routes every topic with
  data to OnBybitData only and the books, tickers and klines stay empty }
procedure sgcTraderBybitSetupSocket(aClient: TsgcWebSocketClient;
  aWS: TsgcWS_API_Bybit; aEndpoint: TsgcTraderBybitEndpoint;
  aTestNet: Boolean = False; const aApiKey: string = '';
  const aApiSecret: string = '');

implementation

uses
  System.JSON, System.NetEncoding,
  // sgc
  sgcWebSocket_Client_Base, sgcTrader_Log;

const
  { longest wait of the destructor for a start or stop thread of a client }
  CS_SGCTRADER_BYBIT_QUIESCE_MS = 30000;
  CS_ENDPOINT_NAME: array [TsgcTraderBybitEndpoint] of string = ('spot',
    'linear', 'private');
  CS_ENDPOINT_CATEGORY: array [bepSpot .. bepLinear]
    of TsgcTraderBybitCategory = (bycSpot, bycLinear);

type
  TsgcTraderBybitWS = class(TsgcWS_API_Bybit)
  public
    property NotifyEvents;
  end;

  { the client of a sink: TsgcTraderWSClient tracks its start and stop
    requests }
  TsgcTraderBybitClient = class(TsgcTraderWSClient)
  end;

  TsgcTraderBybitLevels = array [0 .. $FFFFFF] of TsgcTraderBookLevel;
  PsgcTraderBybitLevels = ^TsgcTraderBybitLevels;

  { exposes the public GET of the sgcWebSockets client with an exact query;
    aPath is the full path (/v5/...) }
  TsgcTraderBybitRestClient = class(TsgcHTTP_API_Bybit)
  public
    function Send(const aPath, aParams: string): string;
    { signed by the component: aQuery for a GET, aBody for a POST }
    function SendPrivate(const aMethod, aPath, aQuery, aBody: string): string;
  end;

function TsgcTraderBybitRestClient.Send(const aPath, aParams: string): string;
begin
  Result := DoHTTP_GET(aPath, aParams);
end;

function TsgcTraderBybitRestClient.SendPrivate(const aMethod, aPath, aQuery,
  aBody: string): string;
begin
  if aMethod = 'POST' then
    Result := DoHTTP_POST_PRIVATE(aPath, aBody)
  else if aQuery <> '' then
    Result := DoHTTP_GET_PRIVATE(aPath + '?' + aQuery)
  else
    Result := DoHTTP_GET_PRIVATE(aPath);
end;

constructor EsgcTraderBybitVenue.Create(const aError: TsgcTraderBybitError);
begin
  inherited Create('Bybit ' + IntToStr(aError.Code) + ' ' + aError.Msg);
  FError := aError;
end;

function DoCategoryOf(const aInstrument: TsgcTraderInstrument)
  : TsgcTraderBybitCategory;
begin
  if aInstrument.Kind = tmkSpot then
    Result := bycSpot
  else
    Result := bycLinear;
end;

function DoCategoryText(const aInstrument: TsgcTraderInstrument): string;
begin
  Result := sgcTraderBybitCategoryName(DoCategoryOf(aInstrument));
end;

function DoFeeKey(const aInstrument: TsgcTraderInstrument): string;
begin
  Result := DoCategoryText(aInstrument) + '|' + aInstrument.NativeSymbol;
end;

function DoIsStop(aType: TsgcTraderOrderType): Boolean;
begin
  Result := aType in [totStopMarket, totStopLimit, totTakeProfitMarket,
    totTakeProfitLimit];
end;

function DoIsLimit(aType: TsgcTraderOrderType): Boolean;
begin
  Result := aType in [totLimit, totStopLimit, totTakeProfitLimit];
end;

function DoHead(const aInstrument: TsgcTraderInstrument): string;
begin
  Result := '{"category":"' + DoCategoryText(aInstrument) + '","symbol":"' +
    aInstrument.NativeSymbol + '"';
end;

function sgcTraderBybitOrderBody(const aOrder: TsgcTraderOrder;
  const aInstrument: TsgcTraderInstrument): string;
const
  CS_TIF: array [TsgcTraderTimeInForce] of string = ('GTC', 'IOC', 'FOK',
    'PostOnly');
  CS_SIDE: array [TsgcTraderSide] of string = ('Buy', 'Sell');
var
  vSpot, vLimit, vStop: Boolean;
  vDirection: Integer;
begin
  if aOrder.Qty.Sign <= 0 then
    raise EsgcTraderBroker.Create('The quantity must be positive');
  if not sgcTraderBybitIsValidOrderLinkId(aOrder.ClientOrderId) then
    raise EsgcTraderBroker.Create('Invalid client order id ' +
      aOrder.ClientOrderId + ' (orderLinkId: 1 to 36 letters, digits, "-" ' +
      'and "_")');
  vSpot := aInstrument.Kind = tmkSpot;
  if vSpot and aOrder.ReduceOnly then
    raise EsgcTraderBroker.Create('Bybit spot has no reduce only orders');
  vLimit := DoIsLimit(aOrder.OrderType);
  vStop := DoIsStop(aOrder.OrderType);
  if vLimit and (aOrder.Price.Sign <= 0) then
    raise EsgcTraderBroker.Create('The limit price must be positive');
  if vStop and (aOrder.StopPrice.Sign <= 0) then
    raise EsgcTraderBroker.Create('The trigger price must be positive');
  Result := DoHead(aInstrument) + ',"side":"' + CS_SIDE[aOrder.Side] +
    '","orderType":"';
  if vLimit then
    Result := Result + 'Limit"'
  else
    Result := Result + 'Market"';
  Result := Result + ',"qty":"' + aOrder.Qty.ToString + '"';
  // ... a spot market buy is in quote units unless marketUnit says base
  if vSpot and not vLimit then
    Result := Result + ',"marketUnit":"baseCoin"';
  if vLimit then
    Result := Result + ',"price":"' + aOrder.Price.ToString + '"';
  if vStop then
  begin
    Result := Result + ',"triggerPrice":"' + aOrder.StopPrice.ToString + '"';
    if vSpot then
      // ... a spot conditional order
      Result := Result + ',"orderFilter":"StopOrder"'
    else
    begin
      // ... 1: triggers when the price rises to triggerPrice, 2: falls to it;
      // ... a stop buys above and sells below, a take profit the other way
      if (aOrder.OrderType in [totStopMarket, totStopLimit])
        = (aOrder.Side = tsBuy) then
        vDirection := 1
      else
        vDirection := 2;
      Result := Result + ',"triggerDirection":' + IntToStr(vDirection);
    end;
  end;
  // ... a market order is always IOC at Bybit
  if vLimit then
    Result := Result + ',"timeInForce":"' + CS_TIF[aOrder.TimeInForce] + '"';
  if aOrder.ReduceOnly then
    Result := Result + ',"reduceOnly":true';
  Result := Result + ',"orderLinkId":"' + aOrder.ClientOrderId + '"}';
end;

function sgcTraderBybitAmendBody(const aOrder: TsgcTraderOrder;
  const aInstrument: TsgcTraderInstrument;
  const aNewPrice, aNewQty: TsgcTraderDecimal): string;
begin
  if (aNewPrice.Sign <= 0) and (aNewQty.Sign <= 0) then
    raise EsgcTraderBroker.Create('Amend: no new price or quantity');
  if (aNewPrice.Sign > 0) and not DoIsLimit(aOrder.OrderType) then
    raise EsgcTraderBroker.Create('Amend: a market order has no price');
  Result := DoHead(aInstrument) + ',"orderLinkId":"' +
    aOrder.ClientOrderId + '"';
  if aNewQty.Sign > 0 then
    Result := Result + ',"qty":"' + aNewQty.ToString + '"';
  if aNewPrice.Sign > 0 then
    Result := Result + ',"price":"' + aNewPrice.ToString + '"';
  Result := Result + '}';
end;

function sgcTraderBybitCancelBody(const aOrder: TsgcTraderOrder;
  const aInstrument: TsgcTraderInstrument): string;
begin
  Result := DoHead(aInstrument) + ',"orderLinkId":"' +
    aOrder.ClientOrderId + '"';
  if (aInstrument.Kind = tmkSpot) and DoIsStop(aOrder.OrderType) then
    Result := Result + ',"orderFilter":"StopOrder"';
  Result := Result + '}';
end;

function sgcTraderBybitCancelAllBody(const aInstrument: TsgcTraderInstrument;
  aStopOrders: Boolean): string;
begin
  Result := DoHead(aInstrument);
  if aStopOrders then
    Result := Result + ',"orderFilter":"StopOrder"';
  Result := Result + '}';
end;

function sgcTraderBybitLeverageBody(const aInstrument: TsgcTraderInstrument;
  aLeverage: Integer): string;
begin
  Result := DoHead(aInstrument) + ',"buyLeverage":"' + IntToStr(aLeverage) +
    '","sellLeverage":"' + IntToStr(aLeverage) + '"}';
end;

function sgcTraderBybitMarginModeBody(aMode: TsgcTraderMarginMode): string;
begin
  // ... REGULAR_MARGIN is the cross margin of a unified account
  if aMode = tmmIsolated then
    Result := '{"setMarginMode":"ISOLATED_MARGIN"}'
  else
    Result := '{"setMarginMode":"REGULAR_MARGIN"}';
end;

function sgcTraderBybitRestList(const aBody, aTopic, aCategory: string;
  out aCursor: string): string;
var
  vRoot: TJSONValue;
  vResult: TJSONObject;
  vList: TJSONArray;
  vTime: Int64;
  i: Integer;
begin
  aCursor := '';
  vRoot := TJSONObject.ParseJSONValue(aBody);
  try
    if not(vRoot is TJSONObject) or not TJSONObject(vRoot)
      .TryGetValue<TJSONObject>('result', vResult) or
      not vResult.TryGetValue<TJSONArray>('list', vList) then
      raise EsgcTraderBroker.Create('Bybit ' + aTopic +
        ': the answer has no result list');
    if not vResult.TryGetValue<string>('nextPageCursor', aCursor) then
      aCursor := '';
    if not TJSONObject(vRoot).TryGetValue<Int64>('time', vTime) then
      vTime := 0;
    if aCategory <> '' then
      for i := 0 to vList.Count - 1 do
        if (vList.Items[i] is TJSONObject) and
          (TJSONObject(vList.Items[i]).GetValue('category') = nil) then
          TJSONObject(vList.Items[i]).AddPair('category', aCategory);
    Result := '{"topic":"' + aTopic + '","creationTime":' + IntToStr(vTime) +
      ',"data":' + vList.ToJSON + '}';
  finally
    vRoot.Free;
  end;
end;

function sgcTraderBybitTopic(const aNativeSymbol: string;
  aStream: TsgcTraderStream; aInterval: TsgcTraderInterval): string;
var
  vInterval: string;
begin
  case aStream of
    stBook:
      Result := 'orderbook.' + IntToStr(CS_SGCTRADER_BYBIT_BOOK_DEPTH) + '.' +
        aNativeSymbol;
    stTrades:
      Result := 'publicTrade.' + aNativeSymbol;
    stTicker:
      Result := 'tickers.' + aNativeSymbol;
  else
    begin
      vInterval := sgcTraderBybitIntervalName(aInterval);
      if vInterval = '' then
        raise EsgcTraderBroker.Create('Bybit has no candles of this interval');
      Result := 'kline.' + vInterval + '.' + aNativeSymbol;
    end;
  end;
end;

procedure sgcTraderBybitSetupSocket(aClient: TsgcWebSocketClient;
  aWS: TsgcWS_API_Bybit; aEndpoint: TsgcTraderBybitEndpoint;
  aTestNet: Boolean = False; const aApiKey: string = '';
  const aApiSecret: string = '');
begin
  aClient.NotifyEvents := neNoSync;
  aClient.TLSOptions.IOHandler := iohSChannel;
  sgcTraderSetConnectTimeouts(aClient);
  aClient.WatchDog.Interval := CS_SGCTRADER_BYBIT_RECONNECT_FIRST_S;
  aClient.WatchDog.MaxInterval := CS_SGCTRADER_BYBIT_RECONNECT_MAX_S;
  aClient.WatchDog.Backoff := wdbExponential;
  aClient.WatchDog.BackoffMultiplier := 2;
  aClient.WatchDog.Jitter := 0;
  aClient.WatchDog.Attempts := 0;
  aClient.WatchDog.Enabled := True;
  // ... NotifyEvents is protected in the component: the subclass publishes it
  TsgcTraderBybitWS(aWS).NotifyEvents := neNoSync;
  // ... every message reaches OnMessage of the client as sent: otherwise
  // ... the component routes the topics with data to OnBybitData only
  aWS.RawMessages := True;
  // ... the adapter sends every topic again on the next up
  aWS.Bybit.Resubscribe := False;
  aWS.Bybit.TestNet := aTestNet;
  // ... with an api key the component connects to /v5/private and sends op
  // ... auth on connect; the public endpoints keep it empty
  if aEndpoint = bepPrivate then
  begin
    aWS.Bybit.ApiKey := aApiKey;
    aWS.Bybit.ApiSecret := aApiSecret;
  end;
  if aEndpoint = bepLinear then
    aWS.BybitClient := bybLinear
  else
    aWS.BybitClient := bybSpot;
  aWS.Client := aClient;
end;

function sgcTraderBybitFrame(const aReqId, aOp: string;
  const aTopics: TArray<string>): string;
var
  i: Integer;
begin
  Result := '{"req_id":"' + aReqId + '","op":"' + aOp + '","args":[';
  for i := 0 to High(aTopics) do
  begin
    if i > 0 then
      Result := Result + ',';
    Result := Result + '"' + aTopics[i] + '"';
  end;
  Result := Result + ']}';
end;

{ TsgcTraderBroker_Bybit.TSink }

destructor TsgcTraderBroker_Bybit.TSink.Destroy;
begin
  if FClient <> nil then
  begin
    FClient.WatchDog.Enabled := False;
    // ... a start or stop thread may still be queued or connecting
    TsgcTraderWSClient(FClient).WaitIdle(CS_SGCTRADER_BYBIT_QUIESCE_MS);
    if FClient.AssignedCS then
    begin
      FClient.EnterCS;
      FClient.LeaveCS;
    end;
    FClient.OnConnect := nil;
    FClient.OnDisconnect := nil;
    FClient.OnMessage := nil;
    FClient.OnError := nil;
    FClient.OnException := nil;
    FClient.OnBeforeWatchDog := nil;
  end;
  try
    FreeAndNil(FWS);
    FreeAndNil(FClient);
  except
    // ... stopping: nothing left to report to
  end;
  inherited;
end;

function TsgcTraderBroker_Bybit.TSink.DoCurrent: Boolean;
begin
  // ... an aligned Integer read is atomic
  Result := FGeneration = FBroker.FGens[FEndpoint];
end;

procedure TsgcTraderBroker_Bybit.TSink.DoPush(const aChannel, aRaw: string);
begin
  if DoCurrent then
    FBroker.DoSocketPush(aChannel, aRaw, FEndpoint = bepPrivate);
end;

procedure TsgcTraderBroker_Bybit.TSink.DoStart;
begin
  TsgcTraderWSClient(FClient).Request(True);
end;

procedure TsgcTraderBroker_Bybit.TSink.DoStop;
begin
  TsgcTraderWSClient(FClient).Request(False);
end;

function TsgcTraderBroker_Bybit.TSink.DoStopped: Boolean;
begin
  // ... Active reads the connection pointer of the client, it does not
  // ... touch the socket
  Result := (FClient = nil) or (TsgcTraderWSClient(FClient).Idle and
    not FClient.Active);
end;

procedure TsgcTraderBroker_Bybit.TSink.OnConnect(Connection: TsgcWSConnection);
begin
  if DoCurrent then
    DoPush(FConnChannel, CS_SGCTRADER_BYBIT_CONN_UP)
  else
    // ... a start that ran after the stop of a retired client: close it
    DoStop;
end;

procedure TsgcTraderBroker_Bybit.TSink.OnDisconnect
  (Connection: TsgcWSConnection; Code: Integer);
begin
  DoPush(FConnChannel, CS_SGCTRADER_BYBIT_CONN_DOWN);
end;

procedure TsgcTraderBroker_Bybit.TSink.OnMessage(Connection: TsgcWSConnection;
  const Text: string);
begin
  DoPush(FDataChannel, Text);
end;

procedure TsgcTraderBroker_Bybit.TSink.OnError(Connection: TsgcWSConnection;
  const Error: string);
begin
  DoPush(FConnChannel, CS_SGCTRADER_BYBIT_CONN_ERROR + Error);
end;

procedure TsgcTraderBroker_Bybit.TSink.OnException(Connection: TsgcWSConnection;
  E: Exception);
begin
  // ... a failed connect arrives here (no connection, no OnError)
  // ... a graceful close of the venue is a disconnect, not an error
  DoPush(FConnChannel, sgcTraderSocketExceptionItem(E,
    CS_SGCTRADER_BYBIT_CONN_ERROR, CS_SGCTRADER_BYBIT_CONN_CLOSED));
end;

procedure TsgcTraderBroker_Bybit.TSink.OnBeforeWatchDog(Sender: TObject;
  var Handled: Boolean);
begin
  // ... the WatchDog keeps its timer and attempts; its start goes through
  // ... DoStart so the destructor knows about the thread
  Handled := True;
  if DoCurrent and not FClient.Active then
    DoStart;
end;

{ TsgcTraderBroker_Bybit }

constructor TsgcTraderBroker_Bybit.Create(const aBrokerId, aProfile: string;
  const aTimeSource: TsgcTraderTimeSource);
var
  vEndpoint: TsgcTraderBybitEndpoint;
  vCategory: TsgcTraderBybitCategory;
begin
  inherited Create(aBrokerId, aProfile, aTimeSource);
  SetCapabilities([bcSpot, bcLinearPerp, bcAmend, bcTestnet, bcLeverage,
    bcMarginMode], CS_SGCTRADER_BYBIT_CLIENT_ID_LEN);
  RateLimiter.AddBucket(CS_SGCTRADER_BYBIT_BUCKET_REST,
    CS_SGCTRADER_BYBIT_REST_PER_WINDOW, CS_SGCTRADER_BYBIT_REST_WINDOW_MS);
  RateLimiter.AddBucket(CS_SGCTRADER_BYBIT_BUCKET_ORDERS,
    CS_SGCTRADER_BYBIT_ORDERS_PER_WINDOW, CS_SGCTRADER_BYBIT_ORDERS_WINDOW_MS);
  FCredLock := TCriticalSection.Create;
  FFees := TDictionary < string, TArray < TsgcTraderDecimal >>.Create;
  FFillIds := TDictionary<string, Boolean>.Create;
  FFillQty := TDictionary<string, TsgcTraderDecimal>.Create;
  FStreams := TDictionary<string, TStreamEntry>.Create;
  FTickers := TDictionary<string, TsgcTraderBybitTicker>.Create;
  for vEndpoint := Low(TsgcTraderBybitEndpoint)
    to High(TsgcTraderBybitEndpoint) do
    FPacers[vEndpoint] := TsgcTraderStreamPacer.Create
      (CS_SGCTRADER_BYBIT_WS_MAX_MESSAGES, CS_SGCTRADER_BYBIT_WS_WINDOW_MS,
      CS_SGCTRADER_BYBIT_WS_BATCH, DoMakePacedSend(vEndpoint), function: Int64
      begin
        Result := Int64(TThread.GetTickCount64);
      end);
  for vCategory := Low(TsgcTraderBybitCategory)
    to High(TsgcTraderBybitCategory) do
    FMarkets[vCategory] := TList<TsgcTraderBybitMarket>.Create;
  FRetired := TsgcTraderRetiredSinks.Create;
  FBook.Init(2 * CS_SGCTRADER_BYBIT_BOOK_DEPTH);
  FTrades.Init(64);
  FKline.Init(4);
end;

destructor TsgcTraderBroker_Bybit.Destroy;
var
  vEndpoint: TsgcTraderBybitEndpoint;
  vCategory: TsgcTraderBybitCategory;
begin
  inherited;
  // ... Stop (inherited) retires them on the engine worker; a broker that was
  // ... never started may still hold some
  for vEndpoint := High(TsgcTraderBybitEndpoint)
    downto Low(TsgcTraderBybitEndpoint) do
    DoRetire(vEndpoint);
  FRetired.Free;
  for vCategory := Low(TsgcTraderBybitCategory)
    to High(TsgcTraderBybitCategory) do
    FMarkets[vCategory].Free;
  FTickers.Free;
  FStreams.Free;
  for vEndpoint := Low(TsgcTraderBybitEndpoint)
    to High(TsgcTraderBybitEndpoint) do
    FPacers[vEndpoint].Free;
  FFillIds.Free;
  FFillQty.Free;
  FFees.Free;
  FCredLock.Free;
end;

procedure TsgcTraderBroker_Bybit.SetCredentials(const aApiKey,
  aApiSecret: string);
begin
  FCredLock.Enter;
  try
    FApiKey := aApiKey;
    FApiSecret := aApiSecret;
  finally
    FCredLock.Leave;
  end;
  HasCredentials := (aApiKey <> '') and (aApiSecret <> '');
end;

function TsgcTraderBroker_Bybit.SupportedOrderKinds: TsgcTraderOrderKinds;
begin
  Result := [tokMarket, tokLimit, tokLimitMaker, tokStopMarket, tokStopLimit,
    tokTakeProfitMarket, tokTakeProfitLimit];
end;

function TsgcTraderBroker_Bybit.DoWeight: TsgcTraderRateCost;
begin
  Result := TsgcTraderRateCost.Create(CS_SGCTRADER_BYBIT_BUCKET_REST, 1);
end;

function TsgcTraderBroker_Bybit.DoOrderWeight: TsgcTraderRateCost;
begin
  Result := TsgcTraderRateCost.Create(CS_SGCTRADER_BYBIT_BUCKET_ORDERS, 1);
end;

function TsgcTraderBroker_Bybit.DoFetchPrivate(aClient: TObject;
const aKey, aMethod, aPath, aQuery, aBody: string): string;
var
  vMethod, vPath, vQuery, vBody: string;
  vError: TsgcTraderBybitError;
begin
  vMethod := aMethod;
  vPath := aPath;
  vQuery := aQuery;
  vBody := aBody;
  Result := FetchRest(aClient, aKey, function(aRestClient: TObject): string
    var
      vClient: TsgcTraderBybitRestClient;
    begin
      vClient := TsgcTraderBybitRestClient(aRestClient);
      FCredLock.Enter;
      try
        vClient.BybitOptions.ApiKey := FApiKey;
        vClient.BybitOptions.ApiSecret := FApiSecret;
      finally
        FCredLock.Leave;
      end;
      try
        Result := vClient.SendPrivate(vMethod, vPath, vQuery, vBody);
      except
        on E: EsgcHTTPAPIProtocolException do
          raise EsgcTraderBrokerHttp.Create(E.ErrorCode, E.RetryAfterMs,
            E.ErrorMessage);
      end;
    end);
  // ... a refusal is HTTP 200 with a retCode
  if sgcTraderBybitParseError(Result, vError) then
    raise EsgcTraderBybitVenue.Create(vError);
end;

function TsgcTraderBroker_Bybit.DoFetchOpenOrders(aClient: TObject;
aCategory: TsgcTraderBybitCategory; const aSettleCoin: string)
  : TArray<TsgcTraderOrder>;
var
  vParsed: TArray<TsgcTraderBybitOrder>;
  vUnknown: TsgcTraderBybitUnknownSet;
  vCategory, vBase, vQuery, vCursor: string;
  vSkipped, vPages, i: Integer;
begin
  Result := nil;
  vCategory := sgcTraderBybitCategoryName(aCategory);
  vBase := 'category=' + vCategory + '&limit=' +
    IntToStr(CS_SGCTRADER_BYBIT_ORDER_PAGE);
  if aSettleCoin <> '' then
    vBase := vBase + '&settleCoin=' + aSettleCoin;
  vCursor := '';
  vPages := 0;
  repeat
    vQuery := vBase;
    if vCursor <> '' then
      vQuery := vQuery + '&cursor=' + vCursor;
    vUnknown := [];
    if not sgcTraderBybitWSParseOrders
      (sgcTraderBybitRestList(DoFetchPrivate(aClient, 'GET /v5/order/realtime?'
      + vQuery, 'GET', '/v5/order/realtime', vQuery, ''), 'order', vCategory,
      vCursor), BrokerId, Instruments, vParsed, vSkipped, vUnknown) then
      raise EsgcTraderBroker.Create('open orders: the answer is not parsed');
    for i := 0 to High(vParsed) do
      if vParsed[i].order.Symbol <> '' then
        Result := Result + [vParsed[i].order];
    Inc(vPages);
  until (vCursor = '') or
    (Length(vParsed) + vSkipped < CS_SGCTRADER_BYBIT_ORDER_PAGE) or
    (vPages >= CS_SGCTRADER_BYBIT_MAX_PAGES);
end;

function TsgcTraderBroker_Bybit.DoFetchPositions(aClient: TObject;
const aSettleCoin: string): TArray<TsgcTraderPosition>;
var
  vParsed: TArray<TsgcTraderBybitPosition>;
  vBase, vQuery, vCursor: string;
  vSkipped, vPages, i: Integer;
begin
  Result := nil;
  vBase := 'category=linear&settleCoin=' + aSettleCoin + '&limit=' +
    IntToStr(CS_SGCTRADER_BYBIT_POSITION_PAGE);
  vCursor := '';
  vPages := 0;
  repeat
    vQuery := vBase;
    if vCursor <> '' then
      vQuery := vQuery + '&cursor=' + vCursor;
    if not sgcTraderBybitWSParsePositions
      (sgcTraderBybitRestList(DoFetchPrivate(aClient, 'GET /v5/position/list?' +
      vQuery, 'GET', '/v5/position/list', vQuery, ''), 'position', 'linear',
      vCursor), BrokerId, Instruments, vParsed, vSkipped) then
      raise EsgcTraderBroker.Create('positions: the answer is not parsed');
    for i := 0 to High(vParsed) do
    begin
      // ... positionIdx 1 and 2 are the two sides of hedge mode
      if vParsed[i].PositionIdx <> 0 then
      begin
        if vParsed[i].position.Qty.Sign <> 0 then
          raise EsgcTraderBroker.Create('the account is in hedge mode (' +
            vParsed[i].NativeSymbol + ' has a position of positionIdx ' +
            IntToStr(vParsed[i].PositionIdx) +
            '), only the one way mode is supported');
        Continue;
      end;
      if (vParsed[i].position.Symbol <> '') and
        (vParsed[i].position.Qty.Sign <> 0) then
        Result := Result + [vParsed[i].position];
    end;
    Inc(vPages);
  until (vCursor = '') or
    (Length(vParsed) + vSkipped < CS_SGCTRADER_BYBIT_POSITION_PAGE) or
    (vPages >= CS_SGCTRADER_BYBIT_MAX_PAGES);
end;

function TsgcTraderBroker_Bybit.DoFetchBalances(aClient: TObject)
  : TArray<TsgcTraderBalance>;
var
  vCoins: TArray<TsgcTraderBybitCoin>;
  vCursor: string;
  i: Integer;
begin
  Result := nil;
  if not sgcTraderBybitWSParseWallet
    (sgcTraderBybitRestList(DoFetchPrivate(aClient,
    'GET /v5/account/wallet-balance?accountType=UNIFIED', 'GET',
    '/v5/account/wallet-balance', 'accountType=UNIFIED', ''), 'wallet', '',
    vCursor), vCoins) then
    raise EsgcTraderBroker.Create('wallet: the answer is not parsed');
  for i := 0 to High(vCoins) do
    Result := Result + [vCoins[i].Balance];
end;

function TsgcTraderBroker_Bybit.DoFetchOrder(aClient: TObject;
const aInstrument: TsgcTraderInstrument; const aClientOrderId: string;
out aOrder: TsgcTraderOrder): Boolean;
const
  CS_PATHS: array [0 .. 1] of string = ('/v5/order/realtime',
    '/v5/order/history');
var
  vParsed: TArray<TsgcTraderBybitOrder>;
  vUnknown: TsgcTraderBybitUnknownSet;
  vCategory, vQuery, vCursor: string;
  vSkipped, i, j: Integer;
begin
  // ... realtime knows the open and the recent orders, history the older
  // ... final ones
  vCategory := DoCategoryText(aInstrument);
  vQuery := 'category=' + vCategory + '&orderLinkId=' + aClientOrderId;
  for j := Low(CS_PATHS) to High(CS_PATHS) do
  begin
    vUnknown := [];
    if not sgcTraderBybitWSParseOrders
      (sgcTraderBybitRestList(DoFetchPrivate(aClient, 'GET ' + CS_PATHS[j] + '?'
      + vQuery, 'GET', CS_PATHS[j], vQuery, ''), 'order', vCategory, vCursor),
      BrokerId, Instruments, vParsed, vSkipped, vUnknown) then
      raise EsgcTraderBroker.Create('query order: the answer is not parsed');
    for i := 0 to High(vParsed) do
      if vParsed[i].order.ClientOrderId = aClientOrderId then
      begin
        aOrder := vParsed[i].order;
        Exit(True);
      end;
  end;
  aOrder := Default (TsgcTraderOrder);
  Result := False;
end;

function TsgcTraderBroker_Bybit.DoFetchExecutions(aClient: TObject;
aCategory: TsgcTraderBybitCategory; const aOrderId, aCursor: string): string;
var
  vSpot: Boolean;
  vOrderId, vCursor, vKey: string;
  vError: TsgcTraderBybitError;
begin
  // ... GET /v5/execution/list with category and orderId, newest first, paged
  // ... by cursor (bybit-exchange.github.io/docs/v5/order/execution)
  vSpot := aCategory = bycSpot;
  vOrderId := aOrderId;
  vCursor := aCursor;
  vKey := 'GET /v5/execution/list?category=' + sgcTraderBybitCategoryName
    (aCategory) + '&orderId=' + aOrderId + '&limit=' +
    IntToStr(CS_SGCTRADER_BYBIT_EXEC_PAGE);
  if aCursor <> '' then
    vKey := vKey + '&cursor=' + aCursor;
  Result := FetchRest(aClient, vKey, function(aRestClient: TObject): string
    var
      vClient: TsgcTraderBybitRestClient;
    begin
      vClient := TsgcTraderBybitRestClient(aRestClient);
      FCredLock.Enter;
      try
        vClient.BybitOptions.ApiKey := FApiKey;
        vClient.BybitOptions.ApiSecret := FApiSecret;
      finally
        FCredLock.Leave;
      end;
      // ... GetExecution sends the category of BybitClient
      if vSpot then
        vClient.BybitClient := bybSpot
      else
        vClient.BybitClient := bybLinear;
      try
        // ... the component encodes the values and nextPageCursor comes
        // ... encoded, so the cursor goes decoded
        Result := vClient.GetExecution('', vOrderId, '', '', 0, 0, '',
          CS_SGCTRADER_BYBIT_EXEC_PAGE, TNetEncoding.URL.Decode(vCursor));
      except
        on E: EsgcHTTPAPIProtocolException do
          raise EsgcTraderBrokerHttp.Create(E.ErrorCode, E.RetryAfterMs,
            E.ErrorMessage);
      end;
    end);
  if sgcTraderBybitParseError(Result, vError) then
    raise EsgcTraderBybitVenue.Create(vError);
end;

procedure TsgcTraderBroker_Bybit.DoApplyFillOnce(const aFill: TsgcTraderFill);
var
  vSum: TsgcTraderDecimal;
begin
  // ... engine worker: an execId is applied once, from the push or a page
  if aFill.TradeId <> '' then
  begin
    if FFillIds.ContainsKey(aFill.ExchangeOrderId + ':' + aFill.TradeId) then
      Exit;
    FFillIds.Add(aFill.ExchangeOrderId + ':' + aFill.TradeId, True);
  end;
  if FFillQty.TryGetValue(aFill.ExchangeOrderId, vSum) then
    FFillQty.AddOrSetValue(aFill.ExchangeOrderId, vSum + aFill.Qty)
  else
    FFillQty.Add(aFill.ExchangeOrderId, aFill.Qty);
  ApplyFill(aFill);
end;

procedure TsgcTraderBroker_Bybit.DoCheckFills(const aOrder: TsgcTraderOrder);
var
  vSum: TsgcTraderDecimal;
begin
  // ... the filled quantity of the order (reconcile or query by orderLinkId)
  // ... is larger than the sum of the fills already applied: trades made
  // ... while the private stream was down are read over REST
  if (aOrder.ExchangeOrderId = '') or (aOrder.FilledQty.Sign <= 0) then
    Exit;
  if not FFillQty.TryGetValue(aOrder.ExchangeOrderId, vSum) then
    vSum := TsgcTraderDecimal.Zero;
  if aOrder.FilledQty > vSum then
    DoFetchFills(aOrder);
end;

procedure TsgcTraderBroker_Bybit.DoFetchFills(const aOrder: TsgcTraderOrder);
var
  vInstrument: TsgcTraderInstrument;
  vCategory: TsgcTraderBybitCategory;
  vOrderId, vCid, vSymbol: string;
begin
  if not Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) then
    Exit;
  vCategory := DoCategoryOf(vInstrument);
  vOrderId := aOrder.ExchangeOrderId;
  vCid := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vParsed, vAll: TArray<TsgcTraderBybitExecution>;
      vBody, vCursor: string;
      vSkipped, vPages: Integer;
    begin
      vAll := nil;
      vCursor := '';
      vPages := 0;
      repeat
        vBody := DoFetchExecutions(aClient, vCategory, vOrderId, vCursor);
        if not sgcTraderBybitWSParseExecutions(sgcTraderBybitRestList(vBody,
          'execution', sgcTraderBybitCategoryName(vCategory), vCursor),
          BrokerId, Instruments, vParsed, vSkipped) then
          raise EsgcTraderBroker.Create('executions: the answer is not parsed');
        vAll := vAll + vParsed;
        Inc(vPages);
      until (vCursor = '') or (Length(vParsed) + vSkipped <
        CS_SGCTRADER_BYBIT_EXEC_PAGE) or
        (vPages >= CS_SGCTRADER_BYBIT_MAX_PAGES);
      PostCommand(procedure
        var
          vFill: TsgcTraderFill;
          j: Integer;
        begin
          for j := 0 to High(vAll) do
            if vAll[j].HasFill and (vAll[j].Fill.Symbol <> '') then
            begin
              vFill := vAll[j].Fill;
              if vFill.ClientOrderId = '' then
                vFill.ClientOrderId := vCid;
              DoApplyFillOnce(vFill);
            end;
        end);
    end, DoRestError('Executions', vSymbol)));
end;

function TsgcTraderBroker_Bybit.DoVenueError(E: Exception;
out aError: TsgcTraderBybitError): Boolean;
begin
  if E is EsgcTraderBybitVenue then
  begin
    aError := EsgcTraderBybitVenue(E).Error;
    Result := True;
  end
  else
    Result := (E is EsgcTraderBrokerHttp) and
      sgcTraderBybitParseError(EsgcTraderBrokerHttp(E).Body, aError);
end;

function TsgcTraderBroker_Bybit.DoIsDefinite(E: Exception): Boolean;
var
  vStatus: Integer;
begin
  if E is EsgcTraderBrokerHttp then
  begin
    vStatus := EsgcTraderBrokerHttp(E).Status;
    Result := (vStatus >= 400) and (vStatus < 500);
  end
  else
    // ... a retCode answer, a rate limit wait that timed out, a stopped
    // ... broker: the venue answered or the request never left
    Result := E is EsgcTraderBroker;
end;

procedure TsgcTraderBroker_Bybit.DoPenalize(E: Exception);
var
  vError: TsgcTraderBybitError;
begin
  if E is EsgcTraderBrokerHttp then
    PenalizeHttp(EsgcTraderBrokerHttp(E).Status, EsgcTraderBrokerHttp(E)
      .RetryAfterMs)
  else if DoVenueError(E, vError) and (vError.Reason = byrRateLimit) then
    // ... 10006 and the other rate limit codes come with HTTP 200
    PenalizeHttp(429, 0);
end;

procedure TsgcTraderBroker_Bybit.DoOrderError(const aClientOrderId,
  aSymbol: string; E: Exception);
var
  vId, vReason: string;
begin
  DoPenalize(E);
  vId := aClientOrderId;
  vReason := DoErrorText(E);
  if not DoIsDefinite(E) then
  begin
    ReportMessage(bekInfo, aSymbol, 'Order ' + vId + ': send status unknown (' +
      vReason + '), it is queried by client order id after the order timeout');
    Exit;
  end;
  PostCommand(procedure
    begin
      ApplyOrderReject(vId, vReason);
    end);
end;

function TsgcTraderBroker_Bybit.DoFetch(aClient: TObject;
const aKey, aPath, aParams: string): string;
var
  vPath, vParams: string;
begin
  vPath := aPath;
  vParams := aParams;
  Result := FetchRest(aClient, aKey, function(aRestClient: TObject): string
    begin
      try
        Result := TsgcTraderBybitRestClient(aRestClient).Send(vPath, vParams);
      except
        on E: EsgcHTTPAPIProtocolException do
          raise EsgcTraderBrokerHttp.Create(E.ErrorCode, E.RetryAfterMs,
            E.ErrorMessage);
      end;
    end);
end;

function TsgcTraderBroker_Bybit.DoErrorText(E: Exception): string;
var
  vError: TsgcTraderBybitError;
begin
  if E is EsgcTraderBrokerHttp then
  begin
    Result := 'HTTP ' + IntToStr(EsgcTraderBrokerHttp(E).Status);
    if sgcTraderBybitParseError(EsgcTraderBrokerHttp(E).Body, vError) then
      Result := Result + ' ' + IntToStr(vError.Code) + ' ' + vError.Msg;
  end
  else
    Result := E.Message;
end;

function TsgcTraderBroker_Bybit.DoRestError(const aWhat, aSymbol: string)
  : TsgcTraderRestError;
var
  vWhat, vSymbol: string;
begin
  vWhat := aWhat;
  vSymbol := aSymbol;
  Result := procedure(E: Exception)
    begin
      DoPenalize(E);
      ReportMessage(bekError, vSymbol, vWhat + ': ' + DoErrorText(E));
    end;
end;

function TsgcTraderBroker_Bybit.DoStreamKey(aEndpoint: TsgcTraderBybitEndpoint;
const aTopic: string): string;
begin
  Result := CS_ENDPOINT_NAME[aEndpoint] + '|' + aTopic;
end;

function TsgcTraderBroker_Bybit.DoCreateSink
  (aEndpoint: TsgcTraderBybitEndpoint): TSink;
var
  vClient: TsgcTraderBybitClient;
  vWS: TsgcTraderBybitWS;
begin
  Result := TSink.Create;
  try
    Result.FBroker := Self;
    Result.FEndpoint := aEndpoint;
    // ... from here on the events of the earlier sinks of the endpoint are
    // ... stale
    Result.FGeneration := TInterlocked.Increment(FGens[aEndpoint]);
    case aEndpoint of
      bepSpot:
        begin
          Result.FConnChannel := CS_SGCTRADER_BYBIT_CH_SPOT_CONN;
          Result.FDataChannel := CS_SGCTRADER_BYBIT_CH_SPOT;
        end;
      bepLinear:
        begin
          Result.FConnChannel := CS_SGCTRADER_BYBIT_CH_LINEAR_CONN;
          Result.FDataChannel := CS_SGCTRADER_BYBIT_CH_LINEAR;
        end;
    else
      begin
        Result.FConnChannel := CS_SGCTRADER_BYBIT_CH_PRIVATE_CONN;
        Result.FDataChannel := CS_SGCTRADER_BYBIT_CH_PRIVATE;
      end;
    end;
    vClient := TsgcTraderBybitClient.Create(nil);
    Result.FClient := vClient;
    vWS := TsgcTraderBybitWS.Create(nil);
    Result.FWS := vWS;
    vClient.OnConnect := Result.OnConnect;
    vClient.OnDisconnect := Result.OnDisconnect;
    vClient.OnMessage := Result.OnMessage;
    vClient.OnError := Result.OnError;
    vClient.OnException := Result.OnException;
    vClient.OnBeforeWatchDog := Result.OnBeforeWatchDog;
    if aEndpoint = bepPrivate then
    begin
      FCredLock.Enter;
      try
        sgcTraderBybitSetupSocket(vClient, vWS, aEndpoint, FTestNet, FApiKey,
          FApiSecret);
      finally
        FCredLock.Leave;
      end;
    end
    else
      sgcTraderBybitSetupSocket(vClient, vWS, aEndpoint, FTestNet);
  except
    Result.Free;
    raise;
  end;
end;

procedure TsgcTraderBroker_Bybit.DoRetire(aEndpoint: TsgcTraderBybitEndpoint);
var
  vSink: TSink;
begin
  vSink := FSinks[aEndpoint];
  if vSink = nil then
    Exit;
  FSinks[aEndpoint] := nil;
  // ... every later event of it is stale
  TInterlocked.Increment(FGens[aEndpoint]);
  vSink.FClient.WatchDog.Enabled := False;
  // ... returns at once, a thread of the component disconnects
  vSink.DoStop;
  FRetired.Add(vSink, vSink.DoStopped);
end;

procedure TsgcTraderBroker_Bybit.DoConnect(aEndpoint: TsgcTraderBybitEndpoint);
begin
  if FSinks[aEndpoint] = nil then
    FSinks[aEndpoint] := DoCreateSink(aEndpoint);
  // ... returns at once: every outcome comes back as a conn item
  FSinks[aEndpoint].DoStart;
end;

procedure TsgcTraderBroker_Bybit.DoSocketPush(const aChannel, aRaw: string;
aCritical: Boolean);
begin
  PushInbound(aChannel, Clock.LocalNow, aRaw, aCritical);
end;

procedure TsgcTraderBroker_Bybit.DoConnectPublic;
begin
  DoConnect(bepSpot);
  DoConnect(bepLinear);
end;

procedure TsgcTraderBroker_Bybit.DoConnectPrivate;
begin
  // ... /v5/private: the component authenticates on connect
  DoConnect(bepPrivate);
end;

procedure TsgcTraderBroker_Bybit.DoDisconnect;
var
  vKeys: TArray<string>;
  vEntry: TStreamEntry;
  vEndpoint: TsgcTraderBybitEndpoint;
  i: Integer;
begin
  for vEndpoint := High(TsgcTraderBybitEndpoint)
    downto Low(TsgcTraderBybitEndpoint) do
  begin
    DoRetire(vEndpoint);
    FUp[vEndpoint] := False;
    FPacers[vEndpoint].Clear;
  end;
  FPublicLive := False;
  FPrivateAuthed := False;
  FPrivateReady := False;
  // ... a new connection holds nothing: every topic is sent again
  vKeys := FStreams.Keys.ToArray;
  for i := 0 to High(vKeys) do
  begin
    vEntry := FStreams[vKeys[i]];
    vEntry.Sent := False;
    FStreams[vKeys[i]] := vEntry;
  end;
end;

procedure TsgcTraderBroker_Bybit.DoWriteFrame
  (aEndpoint: TsgcTraderBybitEndpoint; const aOp: string;
const aTopics: TArray<string>);
begin
  if (FSinks[aEndpoint] = nil) or not FUp[aEndpoint] or (Length(aTopics) = 0)
  then
    Exit;
  Inc(FReqId);
  try
    FSinks[aEndpoint].FClient.WriteData(sgcTraderBybitFrame(IntToStr(FReqId),
      aOp, aTopics));
  except
    on E: Exception do
      ReportMessage(bekError, '', 'Bybit ' + CS_ENDPOINT_NAME[aEndpoint] + ' ' +
        aOp + ': ' + E.Message);
  end;
end;

procedure TsgcTraderBroker_Bybit.DoSendPending
  (aEndpoint: TsgcTraderBybitEndpoint);
var
  vKeys: TArray<string>;
  vEntry: TStreamEntry;
  i: Integer;
begin
  vKeys := FStreams.Keys.ToArray;
  TArray.Sort<string>(vKeys);
  for i := 0 to High(vKeys) do
  begin
    vEntry := FStreams[vKeys[i]];
    if (vEntry.Endpoint = aEndpoint) and not vEntry.Sent then
      FPacers[aEndpoint].Subscribe(vEntry.Topic);
  end;
  FPacers[aEndpoint].Flush;
end;

procedure TsgcTraderBroker_Bybit.DoResubscribeBooks
  (aEndpoint: TsgcTraderBybitEndpoint);
var
  vEntry: TStreamEntry;
  vTopics: TArray<string>;
begin
  // ... the books were reset: an unsubscribe and a subscribe of their topics
  // ... make the venue push new snapshots
  vTopics := nil;
  for vEntry in FStreams.Values do
    if (vEntry.Endpoint = aEndpoint) and vEntry.Sent and (vEntry.Stream = stBook)
    then
      vTopics := vTopics + [vEntry.Topic];
  if Length(vTopics) = 0 then
    Exit;
  TArray.Sort<string>(vTopics);
  while Length(vTopics) > 0 do
  begin
    DoWriteFrame(aEndpoint, 'unsubscribe',
      Copy(vTopics, 0, CS_SGCTRADER_BYBIT_WS_BATCH));
    DoWriteFrame(aEndpoint, 'subscribe',
      Copy(vTopics, 0, CS_SGCTRADER_BYBIT_WS_BATCH));
    FPacers[aEndpoint].Charge(2);
    Delete(vTopics, 0, CS_SGCTRADER_BYBIT_WS_BATCH);
  end;
end;

function TsgcTraderBroker_Bybit.DoMakePacedSend
  (aEndpoint: TsgcTraderBybitEndpoint): TsgcTraderStreamSend;
begin
  // ... a function of its own, so every closure keeps its own endpoint
  Result := procedure(aSubscribe: Boolean; const aNames: TArray<string>)
    begin
      DoPacedSend(aEndpoint, aSubscribe, aNames);
    end;
end;

procedure TsgcTraderBroker_Bybit.DoPacedSend(aEndpoint: TsgcTraderBybitEndpoint;
aSubscribe: Boolean; const aTopics: TArray<string>);
var
  vEntry: TStreamEntry;
  vKey: string;
  i: Integer;
begin
  // ... a topic sent while the connection is down stays unsent and leaves
  // ... with the next up
  if not FUp[aEndpoint] then
    Exit;
  if aSubscribe then
    DoWriteFrame(aEndpoint, 'subscribe', aTopics)
  else
    DoWriteFrame(aEndpoint, 'unsubscribe', aTopics);
  if not aSubscribe then
    Exit;
  for i := 0 to High(aTopics) do
  begin
    vKey := DoStreamKey(aEndpoint, aTopics[i]);
    if not FStreams.TryGetValue(vKey, vEntry) then
      Continue;
    vEntry.Sent := True;
    FStreams[vKey] := vEntry;
  end;
end;

procedure TsgcTraderBroker_Bybit.DoTick;
var
  vEndpoint: TsgcTraderBybitEndpoint;
begin
  inherited;
  // ... a stopped sink is freed once its stop has completed
  FRetired.Sweep(Clock.LocalNow);
  // ... every topic queued since the last tick leaves in paced frames
  for vEndpoint := Low(TsgcTraderBybitEndpoint)
    to High(TsgcTraderBybitEndpoint) do
    if FUp[vEndpoint] then
      FPacers[vEndpoint].Flush;
end;

procedure TsgcTraderBroker_Bybit.DoSubscribe(const aSymbol: string;
aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vInstrument: TsgcTraderInstrument;
  vStream: TsgcTraderStream;
  vEntry: TStreamEntry;
  vKey: string;
  vBook: Boolean;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) or
    (vInstrument.NativeSymbol = '') then
    raise EsgcTraderBroker.Create('unknown instrument ' + aSymbol);
  // ... the account fee rates replace the public defaults
  if HasCredentials and not FFees.ContainsKey(DoFeeKey(vInstrument)) then
    DoLoadFees(aSymbol, vInstrument);
  vBook := False;
  for vStream := Low(TsgcTraderStream) to High(TsgcTraderStream) do
  begin
    if not(vStream in aStreams) then
      Continue;
    vEntry.Symbol := aSymbol;
    vEntry.Stream := vStream;
    if vInstrument.Kind = tmkSpot then
      vEntry.Endpoint := bepSpot
    else
      vEntry.Endpoint := bepLinear;
    vEntry.Topic := sgcTraderBybitTopic(vInstrument.NativeSymbol, vStream,
      aInterval);
    vKey := DoStreamKey(vEntry.Endpoint, vEntry.Topic);
    if FStreams.ContainsKey(vKey) then
      Continue;
    // ... True when it cancelled a pending unsubscribe: still held
    vEntry.Sent := FPacers[vEntry.Endpoint].Subscribe(vEntry.Topic);
    FStreams.Add(vKey, vEntry);
    if vEntry.Sent and (vStream = stBook) then
      vBook := True;
  end;
  // ... no new frame for a book still held: its new store needs a snapshot
  if vBook then
    DoResyncBook(aSymbol);
end;

procedure TsgcTraderBroker_Bybit.DoUnsubscribe(const aSymbol: string;
aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vInstrument: TsgcTraderInstrument;
  vStream: TsgcTraderStream;
  vEntry: TStreamEntry;
  vEndpoint: TsgcTraderBybitEndpoint;
  vKey: string;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) then
    Exit;
  if vInstrument.Kind = tmkSpot then
    vEndpoint := bepSpot
  else
    vEndpoint := bepLinear;
  for vStream := Low(TsgcTraderStream) to High(TsgcTraderStream) do
  begin
    if not(vStream in aStreams) then
      Continue;
    vKey := DoStreamKey(vEndpoint, sgcTraderBybitTopic(vInstrument.NativeSymbol,
      vStream, aInterval));
    if not FStreams.TryGetValue(vKey, vEntry) then
      Continue;
    FStreams.Remove(vKey);
    if vStream = stTicker then
      FTickers.Remove(aSymbol);
    // ... paced like the subscribes; a topic never sent leaves the queue
    FPacers[vEndpoint].Unsubscribe(vEntry.Topic, vEntry.Sent);
  end;
end;

function TsgcTraderBroker_Bybit.DoSequencePolicy(const aSymbol: string)
  : TsgcTraderBookSeqPolicy;
begin
  Result := bspBybit;
end;

function TsgcTraderBroker_Bybit.DoMarketOf(aCategory: TsgcTraderBybitCategory;
const aRoute: TsgcTraderBybitRoute; out aMarket: TsgcTraderBybitMarket)
  : Boolean;
var
  vInstrument: TsgcTraderInstrument;
  vKind: TsgcTraderMarketKind;
  vList: TList<TsgcTraderBybitMarket>;
  i: Integer;
begin
  vList := FMarkets[aCategory];
  for i := 0 to vList.Count - 1 do
    if aRoute.SymbolIs(vList.List[i].NativeSymbol) then
    begin
      aMarket := vList.List[i];
      Exit(True);
    end;
  // ... first message of a symbol: one registry lookup
  if aCategory = bycSpot then
    vKind := tmkSpot
  else
    vKind := tmkLinearPerp;
  Result := (aRoute.SymbolLen > 0) and Instruments.TryGetByNative(BrokerId,
    vKind, aRoute.Symbol, vInstrument) and aMarket.Init(vInstrument);
  if Result then
    vList.Add(aMarket);
end;

procedure TsgcTraderBroker_Bybit.DoHandlePublic
  (aCategory: TsgcTraderBybitCategory; const aRaw: string);
var
  vRoute: TsgcTraderBybitRoute;
  vMarket: TsgcTraderBybitMarket;
  vTicker: TsgcTraderBybitTicker;
  i: Integer;
begin
  if not sgcTraderBybitRoute(aRaw, vRoute) then
    Exit;
  if vRoute.time > 0 then
    NotifyPublicMessage(vRoute.time);
  case vRoute.event of
    byeOrderBook:
      if DoMarketOf(aCategory, vRoute, vMarket) and
        sgcTraderBybitWSParseOrderBook(aRaw, vMarket, FBook) then
        ApplyBookDelta(vMarket.Symbol, Slice(PsgcTraderBybitLevels(FBook.Bids)^,
          FBook.BidCount), Slice(PsgcTraderBybitLevels(FBook.Asks)^,
          FBook.AskCount), FBook.SeqInfo);
    byePublicTrade:
      if DoMarketOf(aCategory, vRoute, vMarket) and
        sgcTraderBybitWSParseTrades(aRaw, vMarket, FTrades) then
        for i := 0 to FTrades.Count - 1 do
          ApplyTrade(sgcTraderBybitToTrade(vMarket, FTrades.Items[i]));
    byeKline:
      if vRoute.IntervalKnown and DoMarketOf(aCategory, vRoute, vMarket) and
        sgcTraderBybitWSParseKline(aRaw, FKline) then
        for i := 0 to FKline.Count - 1 do
          ApplyCandle(vMarket.Symbol, FKline.Interval, FKline.Candles[i]);
    byeTicker:
      if DoMarketOf(aCategory, vRoute, vMarket) then
      begin
        if not FTickers.TryGetValue(vMarket.Symbol, vTicker) then
        begin
          vTicker := Default (TsgcTraderBybitTicker);
          vTicker.Ticker.Symbol := vMarket.Symbol;
          vTicker.Funding.Symbol := vMarket.Symbol;
        end;
        if sgcTraderBybitWSParseTicker(aRaw, vMarket, vTicker) then
        begin
          FTickers.AddOrSetValue(vMarket.Symbol, vTicker);
          ApplyTicker(vTicker.Ticker);
          // ... the linear tickers carry the mark price and the funding
          if (aCategory = bycLinear) and (vTicker.Funding.NextTime > 0) then
            ApplyFunding(vTicker.Funding);
        end;
      end;
    byeResponse:
      if not vRoute.Success then
        ReportMessage(bekError, '', 'Bybit ' + sgcTraderBybitCategoryName
          (aCategory) + ' refused: ' + aRaw);
  end;
end;

procedure TsgcTraderBroker_Bybit.DoHandleConn
  (aEndpoint: TsgcTraderBybitEndpoint; const aRaw: string);
var
  vOther: TsgcTraderBybitEndpoint;
  vKeys: TArray<string>;
  vEntry: TStreamEntry;
  i: Integer;
begin
  if aEndpoint = bepPrivate then
  begin
    if aRaw = CS_SGCTRADER_BYBIT_CONN_UP then
    begin
      if not FUp[bepPrivate] then
      begin
        FUp[bepPrivate] := True;
        FPrivateAuthed := False;
        FPrivateReady := False;
        // ... the component sent op auth: its answer goes on
        NotifyPrivateConnected;
      end;
    end
    else if aRaw = CS_SGCTRADER_BYBIT_CONN_DOWN then
      DoPrivateDown('disconnected')
    else if StartsStr(CS_SGCTRADER_BYBIT_CONN_CLOSED, aRaw) then
      sgcTraderLog.Info('Bybit', 'the venue closed the connection, ' +
        Copy(aRaw, Length(CS_SGCTRADER_BYBIT_CONN_CLOSED) + 1, MaxInt))
    else if StartsStr(CS_SGCTRADER_BYBIT_CONN_ERROR, aRaw) then
      ReportMessage(bekError, '', 'Bybit private: ' + Copy(aRaw,
        Length(CS_SGCTRADER_BYBIT_CONN_ERROR) + 1, MaxInt));
    Exit;
  end;
  if aEndpoint = bepSpot then
    vOther := bepLinear
  else
    vOther := bepSpot;
  if aRaw = CS_SGCTRADER_BYBIT_CONN_UP then
  begin
    FUp[aEndpoint] := True;
    if FUp[vOther] and not FPublicLive then
    begin
      FPublicLive := True;
      NotifyPublicConnected;
      // ... the books of the connection that stayed up were reset too
      DoResubscribeBooks(vOther);
    end;
    DoSendPending(aEndpoint);
  end
  else if aRaw = CS_SGCTRADER_BYBIT_CONN_DOWN then
  begin
    FUp[aEndpoint] := False;
    FPacers[aEndpoint].Clear;
    // ... a new connection holds nothing: its topics are sent again
    vKeys := FStreams.Keys.ToArray;
    for i := 0 to High(vKeys) do
    begin
      vEntry := FStreams[vKeys[i]];
      if vEntry.Endpoint <> aEndpoint then
        Continue;
      vEntry.Sent := False;
      FStreams[vKeys[i]] := vEntry;
    end;
    if FPublicLive then
    begin
      FPublicLive := False;
      NotifyPublicDisconnected;
    end;
  end
  else if StartsStr(CS_SGCTRADER_BYBIT_CONN_CLOSED, aRaw) then
    sgcTraderLog.Info('Bybit', 'the venue closed the connection, ' + Copy(aRaw,
      Length(CS_SGCTRADER_BYBIT_CONN_CLOSED) + 1, MaxInt))
  else if StartsStr(CS_SGCTRADER_BYBIT_CONN_ERROR, aRaw) then
    ReportMessage(bekError, '', 'Bybit ' + CS_ENDPOINT_NAME[aEndpoint] + ': ' +
      Copy(aRaw, Length(CS_SGCTRADER_BYBIT_CONN_ERROR) + 1, MaxInt));
end;

procedure TsgcTraderBroker_Bybit.DoHandleMessage(const aChannel, aRaw: string;
aRecvMs: Int64);
begin
  if aChannel = CS_SGCTRADER_BYBIT_CH_LINEAR then
    DoHandlePublic(bycLinear, aRaw)
  else if aChannel = CS_SGCTRADER_BYBIT_CH_SPOT then
    DoHandlePublic(bycSpot, aRaw)
  else if aChannel = CS_SGCTRADER_BYBIT_CH_LINEAR_CONN then
    DoHandleConn(bepLinear, aRaw)
  else if aChannel = CS_SGCTRADER_BYBIT_CH_SPOT_CONN then
    DoHandleConn(bepSpot, aRaw)
  else if aChannel = CS_SGCTRADER_BYBIT_CH_PRIVATE then
    DoHandlePrivate(aRaw)
  else if aChannel = CS_SGCTRADER_BYBIT_CH_PRIVATE_CONN then
    DoHandleConn(bepPrivate, aRaw);
end;

procedure TsgcTraderBroker_Bybit.DoHandlePrivate(const aRaw: string);
var
  vRoute: TsgcTraderBybitRoute;
  vOrders: TArray<TsgcTraderBybitOrder>;
  vExecutions: TArray<TsgcTraderBybitExecution>;
  vPositions: TArray<TsgcTraderBybitPosition>;
  vCoins: TArray<TsgcTraderBybitCoin>;
  vUnknown: TsgcTraderBybitUnknownSet;
  vSkipped, i: Integer;
begin
  if not sgcTraderBybitRoute(aRaw, vRoute) then
  begin
    ReportMessage(bekError, '', 'Bybit private: malformed message');
    Exit;
  end;
  vUnknown := [];
  case vRoute.event of
    byeResponse:
      DoHandlePrivateAnswer(aRaw);
    byeOrder:
      if sgcTraderBybitWSParseOrders(aRaw, BrokerId, Instruments, vOrders,
        vSkipped, vUnknown) then
      begin
        for i := 0 to High(vOrders) do
          if vOrders[i].order.Symbol <> '' then
            ApplyOrderUpdate(vOrders[i].order);
      end
      else
        ReportMessage(bekError, '', 'Bybit private: order not parsed');
    byeExecution:
      // ... fills come from here and, for a gap of the stream, from
      // ... DoFetchFills, with execFee as a cost; each execId once
      if sgcTraderBybitWSParseExecutions(aRaw, BrokerId, Instruments,
        vExecutions, vSkipped) then
      begin
        for i := 0 to High(vExecutions) do
          if vExecutions[i].HasFill and (vExecutions[i].Fill.Symbol <> '') then
            DoApplyFillOnce(vExecutions[i].Fill);
      end
      else
        ReportMessage(bekError, '', 'Bybit private: execution not parsed');
    byePosition:
      if sgcTraderBybitWSParsePositions(aRaw, BrokerId, Instruments, vPositions,
        vSkipped) then
      begin
        for i := 0 to High(vPositions) do
        begin
          if vPositions[i].PositionIdx <> 0 then
          begin
            // ... hedge mode is not supported (the reconcile fails in it)
            if vPositions[i].position.Qty.Sign <> 0 then
              ReportMessage(bekError, vPositions[i].position.Symbol,
                'Bybit hedge mode position ignored: ' + vPositions[i]
                .NativeSymbol);
            Continue;
          end;
          if vPositions[i].position.Symbol <> '' then
            ApplyPosition(vPositions[i].position);
        end;
      end
      else
        ReportMessage(bekError, '', 'Bybit private: position not parsed');
    byeWallet:
      if sgcTraderBybitWSParseWallet(aRaw, vCoins) then
      begin
        for i := 0 to High(vCoins) do
          ApplyBalance(vCoins[i].Balance);
      end
      else
        ReportMessage(bekError, '', 'Bybit private: wallet not parsed');
  end;
end;

procedure TsgcTraderBroker_Bybit.DoHandlePrivateAnswer(const aRaw: string);
var
  vRoot: TJSONValue;
  vOp, vMsg: string;
  vSuccess: Boolean;
begin
  vOp := '';
  vMsg := '';
  vSuccess := False;
  vRoot := TJSONObject.ParseJSONValue(aRaw);
  try
    if vRoot is TJSONObject then
    begin
      TJSONObject(vRoot).TryGetValue<string>('op', vOp);
      TJSONObject(vRoot).TryGetValue<string>('ret_msg', vMsg);
      TJSONObject(vRoot).TryGetValue<Boolean>('success', vSuccess);
    end;
  finally
    vRoot.Free;
  end;
  if vOp = 'auth' then
  begin
    if not vSuccess then
    begin
      FPrivateAuthed := False;
      NotifyAuthFailed('Bybit auth refused: ' + vMsg);
      Exit;
    end;
    FPrivateAuthed := True;
    NotifyAuthenticated;
    // ... the component keeps no topics (Resubscribe False): every auth
    // ... sends them
    DoWriteFrame(bepPrivate, 'subscribe', ['order', 'execution', 'position',
      'wallet']);
  end
  else if vOp = 'subscribe' then
  begin
    if not vSuccess then
      ReportMessage(bekError, '', 'Bybit private subscribe refused: ' + vMsg)
    else if FPrivateAuthed and not FPrivateReady then
    begin
      // ... starts the reconcile
      FPrivateReady := True;
      NotifyPrivateReady;
    end;
  end;
end;

{ a network loss: the socket closes under the client, which reports the
  disconnect and keeps its WatchDog enabled, so it reconnects by itself
  (Active := False would stop the WatchDog) }
function DoDropConnection(aClient: TsgcWebSocketClient): Boolean;
var
  oConnection: TsgcWSConnection;
begin
  oConnection := aClient.Connection;
  Result := oConnection is TsgcWSConnection_Base_Indy;
  if Result then
    TsgcWSConnection_Base_Indy(oConnection).DisconnectPeer(True);
end;

function TsgcTraderBroker_Bybit.DoDropPrivate: Boolean;
begin
  // ... only a connected private side
  Result := FUp[bepPrivate];
  if not Result then
    Exit;
  if Offline then
  begin
    // ... no socket: the down item its OnDisconnect pushes
    DoSocketPush(CS_SGCTRADER_BYBIT_CH_PRIVATE_CONN,
      CS_SGCTRADER_BYBIT_CONN_DOWN, True);
    Exit;
  end;
  Result := (FSinks[bepPrivate] <> nil) and (FSinks[bepPrivate].FClient <> nil);
  if Result then
    Result := DoDropConnection(FSinks[bepPrivate].FClient);
end;

procedure TsgcTraderBroker_Bybit.DoPrivateDown(const aReason: string);
begin
  FPrivateAuthed := False;
  FPrivateReady := False;
  if FUp[bepPrivate] then
  begin
    FUp[bepPrivate] := False;
    NotifyPrivateDisconnected;
  end;
  ReportMessage(bekInfo, '', 'Bybit private stream: ' + aReason);
end;

function TsgcTraderBroker_Bybit.DoCreateRestClient: TObject;
var
  vClient: TsgcTraderBybitRestClient;
begin
  vClient := TsgcTraderBybitRestClient.Create(nil);
  try
    // SChannel as the WebSocket clients: the app ships no OpenSSL libraries
    vClient.TLSOptions.IOHandler := iohSChannel;
    sgcTraderSetRestTimeouts(vClient);
    vClient.BybitOptions.TestNet := FTestNet;
  except
    vClient.Free;
    raise;
  end;
  Result := vClient;
end;

procedure TsgcTraderBroker_Bybit.DoLoadInstruments;
begin
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vPage: TsgcTraderBybitInstruments;
      vList: TArray<TsgcTraderInstrument>;
      vParams, vCursor: string;
      vPages, i: Integer;
    begin
      vList := nil;
      // ... spot: one answer, no pagination
      vPage := sgcTraderBybitParseInstruments(DoFetch(aClient,
        'GET /v5/market/instruments-info?category=spot',
        '/v5/market/instruments-info', 'category=spot'), BrokerId);
      for i := 0 to High(vPage.Symbols) do
        vList := vList + [vPage.Symbols[i].instrument];
      // ... linear: pages of 1000 while nextPageCursor is set
      vCursor := '';
      vPages := 0;
      repeat
        vParams := 'category=linear&limit=' +
          IntToStr(CS_SGCTRADER_BYBIT_INSTRUMENTS_LIMIT);
        if vCursor <> '' then
          vParams := vParams + '&cursor=' + vCursor;
        vPage := sgcTraderBybitParseInstruments(DoFetch(aClient,
          'GET /v5/market/instruments-info?' + vParams,
          '/v5/market/instruments-info', vParams), BrokerId);
        for i := 0 to High(vPage.Symbols) do
          vList := vList + [vPage.Symbols[i].instrument];
        vCursor := vPage.NextPageCursor;
        Inc(vPages);
      until (vCursor = '') or (vPages >= 20);
      PostCommand(procedure
        begin
          DoApplyAccountFees(vList);
          ApplyInstruments(vList);
        end);
    end, DoRestError('Load instruments', '')));
end;

procedure TsgcTraderBroker_Bybit.DoApplyAccountFees
  (var aList: TArray<TsgcTraderInstrument>);
var
  vRates: TArray<TsgcTraderDecimal>;
  i: Integer;
begin
  for i := 0 to High(aList) do
    if FFees.TryGetValue(DoFeeKey(aList[i]), vRates) and (Length(vRates) = 2)
    then
      sgcTraderSetFees(aList[i], vRates[0], vRates[1], False);
end;

procedure TsgcTraderBroker_Bybit.DoLoadFees(const aSymbol: string;
const aInstrument: TsgcTraderInstrument);
var
  vSymbol, vNative, vKey, vQuery: string;
begin
  vSymbol := aSymbol;
  vNative := aInstrument.NativeSymbol;
  vKey := DoFeeKey(aInstrument);
  FFees.AddOrSetValue(vKey, nil);
  vQuery := 'category=' + DoCategoryText(aInstrument) + '&symbol=' + vNative;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vMaker, vTaker: TsgcTraderDecimal;
    begin
      if not sgcTraderBybitParseFeeRate(DoFetchPrivate(aClient,
        'GET /v5/account/fee-rate?' + vQuery, 'GET', '/v5/account/fee-rate',
        vQuery, ''), vNative, vMaker, vTaker) then
        raise EsgcTraderBroker.Create('fees: the answer has no ' + vNative);
      PostCommand(procedure
        var
          vInstrument: TsgcTraderInstrument;
        begin
          FFees.AddOrSetValue(vKey, [vMaker, vTaker]);
          if Instruments.TryGet(BrokerId, vSymbol, vInstrument) then
          begin
            sgcTraderSetFees(vInstrument, vMaker, vTaker, False);
            Instruments.AddOrUpdate(vInstrument);
          end;
        end);
    end, DoRestError('Fees', vSymbol)));
end;

procedure TsgcTraderBroker_Bybit.DoResyncBook(const aSymbol: string);
var
  vInstrument: TsgcTraderInstrument;
  vEndpoint: TsgcTraderBybitEndpoint;
  vEntry: TStreamEntry;
  vTopic: string;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) then
  begin
    ReportMessage(bekError, aSymbol, 'Book snapshot: unknown instrument');
    Exit;
  end;
  if vInstrument.Kind = tmkSpot then
    vEndpoint := bepSpot
  else
    vEndpoint := bepLinear;
  vTopic := sgcTraderBybitTopic(vInstrument.NativeSymbol, stBook, ti1m);
  // ... a topic not sent yet brings its snapshot with its first subscribe
  if not FStreams.TryGetValue(DoStreamKey(vEndpoint, vTopic), vEntry) or
    not vEntry.Sent then
    Exit;
  // ... the venue pushes a new snapshot after a new subscribe
  DoWriteFrame(vEndpoint, 'unsubscribe', [vTopic]);
  DoWriteFrame(vEndpoint, 'subscribe', [vTopic]);
  FPacers[vEndpoint].Charge(2);
end;

procedure TsgcTraderBroker_Bybit.DoRequestCandles(const aSymbol: string;
aInterval: TsgcTraderInterval; aEndTime: Int64; aCount: Integer);
var
  vInstrument: TsgcTraderInstrument;
begin
  if aCount <= 0 then
    Exit;
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) or
    (sgcTraderBybitIntervalName(aInterval) = '') then
  begin
    ReportMessage(bekError, aSymbol, 'Candles: unknown instrument or interval');
    Exit;
  end;
  if vInstrument.Kind = tmkSpot then
    DoCandlePage(aSymbol, vInstrument.NativeSymbol, bycSpot, aInterval,
      aEndTime, aCount)
  else
    DoCandlePage(aSymbol, vInstrument.NativeSymbol, bycLinear, aInterval,
      aEndTime, aCount);
end;

procedure TsgcTraderBroker_Bybit.DoCandlePage(const aSymbol, aNative: string;
aCategory: TsgcTraderBybitCategory; aInterval: TsgcTraderInterval;
aEndTime: Int64; aRemaining: Integer);
var
  vSymbol, vNative, vParams: string;
  vLimit: Integer;
begin
  vSymbol := aSymbol;
  vNative := aNative;
  vLimit := aRemaining;
  if vLimit > CS_SGCTRADER_BYBIT_KLINE_LIMIT then
    vLimit := CS_SGCTRADER_BYBIT_KLINE_LIMIT;
  vParams := 'category=' + sgcTraderBybitCategoryName(aCategory) + '&symbol=' +
    vNative + '&interval=' + sgcTraderBybitIntervalName(aInterval) + '&limit=' +
    IntToStr(vLimit);
  if aEndTime > 0 then
    vParams := vParams + '&end=' + IntToStr(aEndTime);
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vCandles: TArray<TsgcTraderCandle>;
    begin
      vCandles := sgcTraderBybitParseKlines(DoFetch(aClient,
        'GET /v5/market/kline?' + vParams, '/v5/market/kline', vParams),
        aInterval, Clock.ServerNow);
      if Length(vCandles) > 0 then
        PostCommand(procedure
          begin
            ApplyCandleHistory(vSymbol, aInterval, vCandles);
          end);
      // ... a full page and more wanted: the page before the oldest candle
      if (Length(vCandles) = vLimit) and (aRemaining > vLimit) then
        DoCandlePage(vSymbol, vNative, aCategory, aInterval,
          vCandles[0].OpenTime - 1, aRemaining - vLimit);
    end, DoRestError('Candles', aSymbol)));
end;

procedure TsgcTraderBroker_Bybit.DoReconcile(aGeneration: Integer);
begin
  EnqueueRest(TsgcTraderRestJob.Create
    ([TsgcTraderRateCost.Create(CS_SGCTRADER_BYBIT_BUCKET_REST, 6)],
    procedure(aClient: TObject)
    var
      vOrders: TArray<TsgcTraderOrder>;
      vPositions: TArray<TsgcTraderPosition>;
      vBalances: TArray<TsgcTraderBalance>;
    begin
      // ... linear open orders need a symbol or a settle coin
      vOrders := DoFetchOpenOrders(aClient, bycSpot, '') +
        DoFetchOpenOrders(aClient, bycLinear, 'USDT') +
        DoFetchOpenOrders(aClient, bycLinear, 'USDC');
      vPositions := DoFetchPositions(aClient, 'USDT') +
        DoFetchPositions(aClient, 'USDC');
      vBalances := DoFetchBalances(aClient);
      PostCommand(procedure
        var
          k: Integer;
        begin
          CompleteReconcile(aGeneration, True, vOrders, vPositions, vBalances);
          // ... fills made while the private stream was down
          for k := 0 to High(vOrders) do
            DoCheckFills(vOrders[k]);
        end);
    end, procedure(E: Exception)
    var
      vReason: string;
    begin
      DoPenalize(E);
      vReason := 'Reconcile: ' + DoErrorText(E);
      PostCommand(procedure
        begin
          CompleteReconcile(aGeneration, False, [], [], [], vReason);
        end);
    end));
end;

procedure TsgcTraderBroker_Bybit.DoSendOrder(const aOrder: TsgcTraderOrder);
var
  vInstrument: TsgcTraderInstrument;
  vId, vSymbol, vKey, vBody: string;
begin
  if not Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aOrder.Symbol);
  // ... raises for an order the venue cannot place: the base rejects it
  vBody := sgcTraderBybitOrderBody(aOrder, vInstrument);
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  vKey := 'POST /v5/order/create?orderLinkId=' + vId;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight, DoOrderWeight],
    procedure(aClient: TObject)
    var
      vOrderId, vLinkId: string;
      vError: TsgcTraderBybitError;
      vTime: Int64;
    begin
      if not sgcTraderBybitParseOrderAck(DoFetchPrivate(aClient, vKey, 'POST',
        '/v5/order/create', '', vBody), vOrderId, vLinkId, vError) then
        raise EsgcTraderBybitVenue.Create(vError);
      vTime := Clock.ServerNow;
      // ... the order stream reports the status and the fills
      PostCommand(procedure
        begin
          ApplyOrderAck(vId, vOrderId, vTime);
        end);
    end, procedure(E: Exception)
    begin
      DoOrderError(vId, vSymbol, E);
    end));
end;

procedure TsgcTraderBroker_Bybit.DoSendAmend(const aOrder: TsgcTraderOrder;
const aNewPrice, aNewQty: TsgcTraderDecimal);
var
  vInstrument: TsgcTraderInstrument;
  vId, vSymbol, vKey, vBody: string;
begin
  if not Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aOrder.Symbol);
  vBody := sgcTraderBybitAmendBody(aOrder, vInstrument, aNewPrice, aNewQty);
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  vKey := 'POST /v5/order/amend?orderLinkId=' + vId;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight, DoOrderWeight],
    procedure(aClient: TObject)
    var
      vOrderId, vLinkId: string;
      vError: TsgcTraderBybitError;
    begin
      if not sgcTraderBybitParseOrderAck(DoFetchPrivate(aClient, vKey, 'POST',
        '/v5/order/amend', '', vBody), vOrderId, vLinkId, vError) then
        raise EsgcTraderBybitVenue.Create(vError);
      // ... the answer has the ids only: the order stream reports the new
      // ... price and quantity
      ReportMessage(bekInfo, vSymbol, 'Amend ' + vId +
        ': accepted, waiting for the order stream');
    end, procedure(E: Exception)
    var
      vReason: string;
    begin
      DoPenalize(E);
      vReason := DoErrorText(E);
      if not DoIsDefinite(E) then
      begin
        ReportMessage(bekInfo, vSymbol, 'Amend ' + vId + ': status unknown (' +
          vReason + '), the order stream or the next query reports it');
        Exit;
      end;
      ReportMessage(bekError, vSymbol, 'Amend ' + vId + ': ' + vReason);
    end));
end;

procedure TsgcTraderBroker_Bybit.DoSendCancel(const aOrder: TsgcTraderOrder);
var
  vInstrument: TsgcTraderInstrument;
  vId, vSymbol, vKey, vBody: string;
begin
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  if not Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) then
  begin
    PostCommand(procedure
      begin
        ApplyCancelReject(vId, 'Unknown instrument ' + vSymbol);
      end);
    Exit;
  end;
  vBody := sgcTraderBybitCancelBody(aOrder, vInstrument);
  vKey := 'POST /v5/order/cancel?orderLinkId=' + vId;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight, DoOrderWeight],
    procedure(aClient: TObject)
    var
      vOrderId, vLinkId: string;
      vError: TsgcTraderBybitError;
    begin
      // ... the answer has the ids only: the order stream reports Cancelled
      if not sgcTraderBybitParseOrderAck(DoFetchPrivate(aClient, vKey, 'POST',
        '/v5/order/cancel', '', vBody), vOrderId, vLinkId, vError) then
        raise EsgcTraderBybitVenue.Create(vError);
    end, procedure(E: Exception)
    var
      vError: TsgcTraderBybitError;
      vReason: string;
    begin
      DoPenalize(E);
      vReason := DoErrorText(E);
      if not DoIsDefinite(E) then
      begin
        ReportMessage(bekInfo, vSymbol, 'Cancel ' + vId + ': status unknown (' +
          vReason + '), it is queried after the order timeout');
        Exit;
      end;
      // ... 110001, 110008, 110010, 170142, 170213: unknown or already final
      if DoVenueError(E, vError) and (vError.Reason = byrUnknownOrder) then
        PostCommand(procedure
          begin
            DoCancelUnknown(vId, vReason);
          end)
      else
        PostCommand(procedure
          begin
            ApplyCancelReject(vId, vReason);
          end);
    end));
end;

function TsgcTraderBroker_Bybit.DoSendCancelAll(const aSymbol: string;
const aOrders: TArray<TsgcTraderOrder>): Boolean;
var
  vGroups: TObjectDictionary<string, TList<string>>;
  vIds: TList<string>;
  vInstrument: TsgcTraderInstrument;
  vKey: string;
  vStops: Boolean;
  i: Integer;
begin
  // one POST /v5/order/cancel-all per symbol, and per orderFilter on spot
  // (StopOrder for the conditional orders); the base moves aOrders to
  // pending_cancel
  vGroups := TObjectDictionary < string, TList < string >>
    .Create([doOwnsValues]);
  try
    for i := 0 to High(aOrders) do
    begin
      vStops := DoIsStop(aOrders[i].OrderType) and
        Instruments.TryGet(BrokerId, aOrders[i].Symbol, vInstrument) and
        (vInstrument.Kind = tmkSpot);
      vKey := aOrders[i].Symbol + '|' + BoolToStr(vStops, True);
      if not vGroups.TryGetValue(vKey, vIds) then
      begin
        vIds := TList<string>.Create;
        vGroups.Add(vKey, vIds);
      end;
      vIds.Add(aOrders[i].ClientOrderId);
    end;
    for vKey in vGroups.Keys do
      DoCancelAllVenueSend(Copy(vKey, 1, Pos('|', vKey) - 1),
        vGroups[vKey].ToArray, EndsStr('|True', vKey));
  finally
    vGroups.Free;
  end;
  Result := True;
end;

procedure TsgcTraderBroker_Bybit.DoCancelAllVenueSend(const aSymbol: string;
const aIds: TArray<string>; aStopOrders: Boolean);
var
  vInstrument: TsgcTraderInstrument;
  vKey, vBody, vSym: string;
  vList: TArray<string>;
begin
  vSym := aSymbol;
  vList := aIds;
  if not Instruments.TryGet(BrokerId, vSym, vInstrument) then
  begin
    PostCommand(procedure
      var
        j: Integer;
      begin
        for j := 0 to High(vList) do
          ApplyCancelReject(vList[j], 'Unknown instrument ' + vSym);
      end);
    Exit;
  end;
  vBody := sgcTraderBybitCancelAllBody(vInstrument, aStopOrders);
  vKey := 'POST /v5/order/cancel-all?category=' + DoCategoryText(vInstrument) +
    '&symbol=' + vInstrument.NativeSymbol;
  if aStopOrders then
    vKey := vKey + '&orderFilter=StopOrder';
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight, DoOrderWeight],
    procedure(aClient: TObject)
    begin
      DoFetchPrivate(aClient, vKey, 'POST', '/v5/order/cancel-all', '', vBody);
      // ... the order stream reports every order, or the order timeout
      // ... queries it; a final status is never guessed
      ReportMessage(bekInfo, vSym, 'Cancel all: accepted for ' +
        IntToStr(Length(vList)) + ' orders, waiting for their final status');
    end, procedure(E: Exception)
    var
      vReason: string;
    begin
      DoPenalize(E);
      vReason := DoErrorText(E);
      if not DoIsDefinite(E) then
      begin
        ReportMessage(bekInfo, vSym, 'Cancel all: status unknown (' + vReason +
          '), the orders are queried after the order timeout');
        Exit;
      end;
      PostCommand(procedure
        var
          j: Integer;
        begin
          for j := 0 to High(vList) do
            ApplyCancelReject(vList[j], vReason);
        end);
    end));
end;

procedure TsgcTraderBroker_Bybit.DoQueryOrder(const aOrder: TsgcTraderOrder);
begin
  DoQueryByClientId(aOrder, False);
end;

procedure TsgcTraderBroker_Bybit.DoCancelUnknown(const aClientOrderId,
  aReason: string);
var
  vOrder: TsgcTraderOrder;
  vPosition: TsgcTraderPosition;
  vFlat: Boolean;
  vText: string;
begin
  // Bybit does not know the order as open: it was filled or canceled before
  // the cancel arrived. The order is reconciled by client order id, the
  // cancel is never resent.
  if not Orders.TryGetByClientId(aClientOrderId, vOrder) then
    Exit;
  vFlat := True;
  for vPosition in Positions do
    if vPosition.Symbol = vOrder.Symbol then
      vFlat := False;
  // a reduce only order of a flat position: the cancel of the hub, info
  // only; any other cancel is the user's: a warning, not an error
  if not(vOrder.ReduceOnly and vFlat) then
  begin
    vText := 'Cancel ' + aClientOrderId + ' rejected: ' + aReason;
    sgcTraderLog.Warn('Bybit', vText);
    ReportMessage(bekInfo, vOrder.Symbol, vText);
  end;
  // back to the open status without a message, the query sets the final one
  ApplyCancelReject(aClientOrderId, '');
  DoQueryByClientId(vOrder, True);
end;

procedure TsgcTraderBroker_Bybit.DoCancelNotFound(const aClientOrderId,
  aSymbol: string);
var
  vOrder: TsgcTraderOrder;
begin
  // final so long ago that Bybit no longer lists it
  if not Orders.TryGetByClientId(aClientOrderId, vOrder) or
    (vOrder.Status in [tosFilled, tosCanceled, tosRejected, tosExpired]) then
    Exit;
  vOrder.Status := tosCanceled;
  ApplyOrderUpdate(vOrder);
  ReportMessage(bekInfo, aSymbol, 'cancel: ' + aClientOrderId +
    ' already final (not found)');
end;

procedure TsgcTraderBroker_Bybit.DoQueryByClientId(const aOrder
  : TsgcTraderOrder; aAfterCancel: Boolean);
var
  vAfter: Boolean;
  vInstrument: TsgcTraderInstrument;
  vId, vSymbol: string;
begin
  vAfter := aAfterCancel;
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  if not Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) then
  begin
    ReportMessage(bekError, vSymbol, 'Query order ' + vId +
      ': unknown instrument');
    Exit;
  end;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vOrder: TsgcTraderOrder;
      vFound: Boolean;
    begin
      vFound := DoFetchOrder(aClient, vInstrument, vId, vOrder);
      PostCommand(procedure
        begin
          if not vFound then
          begin
            if vAfter then
              DoCancelNotFound(vId, vSymbol)
            else
              ApplyOrderNotFound(vId, 'Not found at Bybit (realtime, history)');
            Exit;
          end;
          ApplyOrderUpdate(vOrder);
          // ... fills the order made while the private stream was down
          DoCheckFills(vOrder);
          if vAfter and (vOrder.Status in [tosFilled, tosCanceled, tosRejected,
            tosExpired]) then
            ReportMessage(bekInfo, vSymbol, 'cancel: ' + vId +
              ' already final (' + sgcTraderEnumToStr(vOrder.Status) + ')');
        end);
    end, procedure(E: Exception)
    var
      vReason: string;
    begin
      DoPenalize(E);
      vReason := DoErrorText(E);
      PostCommand(procedure
        begin
          ApplyQueryFailed(vId, vReason);
        end);
    end));
end;

procedure TsgcTraderBroker_Bybit.DoUpdatePositions(const aSymbol: string;
aLeverage: Integer; aSetMode: Boolean; aMode: TsgcTraderMarginMode);
var
  vPositions: TArray<TsgcTraderPosition>;
  i: Integer;
begin
  vPositions := Positions;
  for i := 0 to High(vPositions) do
    if (aSymbol = '') or (vPositions[i].Symbol = aSymbol) then
    begin
      if aLeverage > 0 then
        vPositions[i].Leverage := aLeverage;
      if aSetMode then
        vPositions[i].MarginMode := aMode;
      ApplyPosition(vPositions[i]);
    end;
end;

procedure TsgcTraderBroker_Bybit.DoSetLeverage(const aSymbol: string;
aLeverage: Integer);
var
  vInstrument: TsgcTraderInstrument;
  vSymbol, vKey, vBody: string;
  vLeverage: Integer;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aSymbol);
  if vInstrument.Kind = tmkSpot then
    raise EsgcTraderBroker.Create('Bybit leverage is set on linear contracts');
  if (aLeverage < 1) or ((vInstrument.MaxLeverage > 0) and
    (aLeverage > vInstrument.MaxLeverage)) then
    raise EsgcTraderBroker.Create('Leverage ' + IntToStr(aLeverage) +
      ' is outside 1 to ' + IntToStr(vInstrument.MaxLeverage));
  vSymbol := aSymbol;
  vLeverage := aLeverage;
  vBody := sgcTraderBybitLeverageBody(vInstrument, aLeverage);
  vKey := 'POST /v5/position/set-leverage?leverage=' + IntToStr(aLeverage) +
    '&symbol=' + vInstrument.NativeSymbol;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    begin
      try
        DoFetchPrivate(aClient, vKey, 'POST', '/v5/position/set-leverage',
          '', vBody);
      except
        // ... 110043: the leverage is already the requested one
        on E: EsgcTraderBybitVenue do
          if E.Error.Code <> CS_SGCTRADER_BYBIT_NO_LEVERAGE_CHANGE then
            raise;
      end;
      PostCommand(procedure
        begin
          DoUpdatePositions(vSymbol, vLeverage, False, tmmCross);
          ReportMessage(bekInfo, vSymbol, 'Leverage set to ' +
            IntToStr(vLeverage));
        end);
    end, DoRestError('Set leverage', aSymbol)));
end;

procedure TsgcTraderBroker_Bybit.DoSetMarginMode(const aSymbol: string;
aMode: TsgcTraderMarginMode);
var
  vInstrument: TsgcTraderInstrument;
  vSymbol, vKey, vBody: string;
  vMode: TsgcTraderMarginMode;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aSymbol);
  if vInstrument.Kind = tmkSpot then
    raise EsgcTraderBroker.Create('Bybit margin mode applies to contracts');
  vSymbol := aSymbol;
  vMode := aMode;
  // ... a unified account has one margin mode: the request of one symbol
  // ... sets it for the whole account
  vBody := sgcTraderBybitMarginModeBody(aMode);
  vKey := 'POST /v5/account/set-margin-mode?mode=' + sgcTraderEnumToStr(aMode);
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    begin
      DoFetchPrivate(aClient, vKey, 'POST', '/v5/account/set-margin-mode',
        '', vBody);
      PostCommand(procedure
        begin
          DoUpdatePositions('', 0, True, vMode);
          ReportMessage(bekInfo, vSymbol, 'Margin mode set to ' +
            sgcTraderEnumToStr(vMode) + ' for the whole account (Bybit sets ' +
            'it per unified account, not per symbol)');
        end);
    end, DoRestError('Set margin mode', aSymbol)));
end;

function TsgcTraderBroker_Bybit.DoDropPublic: Boolean;
begin
  Result := True;
  // ... a replay has no socket: the down item its OnDisconnect pushes
  if Offline then
  begin
    DoSocketPush(CS_SGCTRADER_BYBIT_CH_SPOT_CONN,
      CS_SGCTRADER_BYBIT_CONN_DOWN, False);
    DoSocketPush(CS_SGCTRADER_BYBIT_CH_LINEAR_CONN,
      CS_SGCTRADER_BYBIT_CONN_DOWN, False);
    Exit;
  end;
  // ... the socket closes under the client and its WatchDog reconnects;
  // ... a connection already down is reconnecting
  if (FSinks[bepSpot] <> nil) and (FSinks[bepSpot].FClient <> nil) then
    DoDropConnection(FSinks[bepSpot].FClient);
  if (FSinks[bepLinear] <> nil) and (FSinks[bepLinear].FClient <> nil) then
    DoDropConnection(FSinks[bepLinear].FClient);
end;

function TsgcTraderBroker_Bybit.DoPublicKeepAliveMs: Int64;
begin
  // ... a quiet book stays silent: the component sends op ping every 20 s,
  // ... its pong reaches the engine
  Result := 20000;
end;

end.
