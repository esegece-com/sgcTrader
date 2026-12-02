{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Broker_BinanceFutures;

{$I sgcVer.inc}
{ Binance USD-M perpetual futures adapter (TsgcTraderBroker_BinanceUSDM).

  Phase 2.4b1 is the REST side, through a TsgcHTTP_API_Binance_Futures_Rest
  per REST worker (fapi.binance.com, testnet.binancefuture.com with
  TestNet): instruments (exchangeInfo, PERPETUAL contracts), book snapshots
  (depth), candle history with paging (klines), mark price and funding
  (premiumIndex, fetched when a ticker is subscribed, then ApplyFunding),
  reconcile (openOrders, positionRisk v3 with the leverage and margin mode
  of symbolConfig, account v3), place, amend (PUT /fapi/v1/order, same
  client order id), cancel, the venue cancel all of a symbol
  (DoSendCancelAll, DELETE /fapi/v1/allOpenOrders), the query of an
  unknown order, leverage (SetLeverage) and margin mode (SetMarginMode).
  Phase 2.4b2 is the WebSocket side: one TsgcWSAPI_Binance_Futures and
  client per fstream endpoint, because the component routes a connection
  to one path. /public carries the book (<native>@depth@100ms, sequence
  policy bspBinanceFutures with U, u and pu), /market carries trades
  (@aggTrade), candles (@kline_<interval>) and a ticker subscription
  (@ticker and @markPrice@1s, the mark price and funding go to
  ApplyFunding; its @bookTicker is on /public, because the futures
  24hrTicker has no bid and ask: the engine worker merges the best bid and
  ask into the stored ticker and a 24hrTicker keeps the last ones, the
  ticker Time is the newest event time of both) and /private is the user
  data stream of a listenKey, which
  the component creates, keeps alive every 10 minutes and renews after
  listenKeyExpired. Each connection is owned by a sink with a generation
  guard as in the spot adapter: the connect returns at once and every
  outcome comes back as a conn item (pubconn, mktconn, privconn: up, down,
  shutdown, error). The session follows /public only: its down resets the
  books and its up resyncs them (REST snapshot), while a /market reconnect
  leaves the books alone. The component replays its subscriptions after a
  reconnect; the adapter hands each stream to the component of its
  endpoint once, from the up item (a subscription made before the
  handshake would wait for the next replay). The /private up is the
  private ready (the listenKey stream needs no login) and starts the
  reconcile; listenKeyExpired, a serverShutdown notice and a disconnect
  are the private disconnect. ORDER_TRADE_UPDATE gives the order update
  and its fill (x = CALCULATED is a liquidation fill, also reported as
  bekInfo). Fills come from the stream; when the reconcile or the query of
  an order shows a filled quantity above the applied fills (trades made
  while the stream was down), the trades of the order are read with
  GET /fapi/v1/userTrades. A trade is applied once by trade id whatever
  path brings it, and a REST answer only moves the cumulative filled
  quantity, which never goes back, so a fill is never counted twice.
  ACCOUNT_UPDATE sets the wallet balances (Locked is kept
  until the next reconcile) and the one way positions (the stored leverage
  is kept); MARGIN_CALL is reported as bekInfo; TRADE_LITE is dropped.

  Model: quantities are base asset units (contract size 1, no conversion);
  the account must be in one way position mode: a LONG or SHORT position
  side in positionRisk (hedge mode) fails the reconcile, so trading stays
  off. closePosition orders count as reduce only (parse layer).

  Capabilities: bcLinearPerp, bcAmend, bcTestnet, bcLeverage (1 to 125),
  bcMarginMode, client order ids up to 36 characters. Orders: market and
  limit, time in force GTC, IOC, FOK and post only (GTX), reduce only
  (reduceOnly=true). Stop, take profit, trailing stop and GTD orders are
  refused. Prices and quantities on the wire are the exact decimal text of
  TsgcTraderDecimal. Amend changes the price and the quantity of a limit
  order (Binance needs both: an empty one keeps the current value).

  Threads: SetCredentials, TestNet and the base properties are set on the
  owner thread before Start. Every REST worker creates its own client; the
  API secret is only handed to those clients, never logged or stored.

  Request keys (see Adapter rules in sgcTrader_Broker) and the request
  weight of each request (bucket "weight", 2400 per minute; orders and
  amends also take one from "orders10s", 300 per 10 s, and "orders1m",
  1200 per minute, the rateLimits of exchangeInfo). Weights from the USD-M
  pages of developers.binance.com (2026-11):
  - GET /fapi/v1/exchangeInfo (1)
  - GET /fapi/v1/depth?limit=1000&symbol=<native> (20)
  - GET /fapi/v1/klines?[endTime=<ms>&]interval=<i>&limit=<n>&symbol=<native>
  (1 below 100, 2 below 500, 5 up to 1000; pages of 1000 walk back in time)
  - GET /fapi/v1/premiumIndex?symbol=<native> (1)
  - GET /fapi/v1/openOrders (40, every symbol), GET /fapi/v3/positionRisk
  (5), GET /fapi/v1/symbolConfig (5) and GET /fapi/v3/account (5)
  - POST /fapi/v1/order?newClientOrderId=<id>&symbol=<native> (0, plus the
  two order counts), newOrderRespType=RESULT
  - PUT /fapi/v1/order?origClientOrderId=<id>&symbol=<native> (0, plus the
  two order counts)
  - DELETE /fapi/v1/order?origClientOrderId=<id>&symbol=<native> (1)
  - DELETE /fapi/v1/allOpenOrders?symbol=<native> (1)
  - GET /fapi/v1/order?origClientOrderId=<id>&symbol=<native> (1)
  - POST /fapi/v1/leverage?leverage=<n>&symbol=<native> (1)
  - POST /fapi/v1/marginType?marginType=<ISOLATED|CROSSED>&symbol=<native>
  (1)
  - GET /fapi/v1/time (1, server time sync)
  After every REST answer the used counts of the response headers sync the
  limiter (sgcTraderBinanceUSDMSyncRateLimits: X-MBX-USED-WEIGHT-1M,
  X-MBX-ORDER-COUNT-10S and X-MBX-ORDER-COUNT-1M); a fixture answer has no
  headers and keeps the local accounting.

  The requests are signed by the protected methods of the sgcWebSockets
  client with the parameter text built here (the same text its decimal
  text overloads NewOrder and ModifyOrder send), because the timestamp
  must come from Clock.ServerNow: those overloads stamp the request with
  the component clock, which the -1021 resync of this adapter cannot move.

  Errors: as the spot adapter (EsgcTraderBrokerHttp, 429 and 418 penalize,
  -1021 syncs the time and retries a request that is not an order once, an
  order is never resent, 5xx and transport errors leave it pending_new for
  the query by client order id), with the codes of
  sgcTraderBinanceFuturesErrorReason. The cancel all answer has no orders:
  the orders stay pending_cancel until the order stream (2.4b2) reports
  them or the order timeout queries them. -4046 (margin type already set)
  is a success of SetMarginMode. }

interface

uses
  System.SysUtils, System.Classes, System.SyncObjs, System.StrUtils,
  System.Generics.Collections,
  // sgc
  sgcWebSocket_Types, sgcWebSocket_Classes, sgcWebSocket_Classes_Indy,
  sgcWebSocket, sgcWebSocket_APIs,
  sgcHTTP_API, sgcHTTP_API_Binance, sgcTrader_Decimal, sgcTrader_Types,
  sgcTrader_Instruments, sgcTrader_OrderBook, sgcTrader_Candles,
  sgcTrader_RateLimit, sgcTrader_Clock, sgcTrader_Broker, sgcTrader_Timeouts,
  sgcTrader_Binance_Parse, sgcTrader_BinanceFutures_Parse,
  sgcTrader_Broker_Binance, sgcTrader_Log;

const
  CS_SGCTRADER_BINANCE_USDM_CLIENT_ID_LEN = 36;
  { USD-M market data connections: Binance closes one above 10 incoming
    messages per second and holds at most 200 streams on it; at most 8
    frames in any CS_SGCTRADER_BINANCE_WS_WINDOW_MS (see the spot unit) }
  CS_SGCTRADER_BINANCE_USDM_WS_MAX_MESSAGES = 8;
  CS_SGCTRADER_BINANCE_USDM_MAX_STREAMS = 200;
  CS_SGCTRADER_BINANCE_USDM_DEPTH_LIMIT = 1000;
  CS_SGCTRADER_BINANCE_USDM_KLINES_LIMIT = 1000;
  { trades per page of GET /fapi/v1/userTrades and the most pages read for
    the fills of one order made while the user data stream was down }
  CS_SGCTRADER_BINANCE_USDM_USER_TRADES_LIMIT = 1000;
  CS_SGCTRADER_BINANCE_USDM_MAX_FILL_PAGES = 10;
  CS_SGCTRADER_BINANCE_USDM_MAX_LEVERAGE = 125;
  CS_SGCTRADER_BINANCE_BUCKET_ORDERS_1M = 'orders1m';
  { the margin type is already the requested one }
  CS_SGCTRADER_BINANCE_USDM_NO_MARGIN_CHANGE = -4046;
  { request weights of Binance USD-M futures (see the unit header) }
  CS_SGCTRADER_BINANCE_USDM_W_EXCHANGE_INFO = 1;
  CS_SGCTRADER_BINANCE_USDM_W_DEPTH_1000 = 20;
  CS_SGCTRADER_BINANCE_USDM_W_PREMIUM_INDEX = 1;
  CS_SGCTRADER_BINANCE_USDM_W_OPEN_ORDERS_ALL = 40;
  CS_SGCTRADER_BINANCE_USDM_W_POSITION_RISK = 5;
  CS_SGCTRADER_BINANCE_USDM_W_SYMBOL_CONFIG = 5;
  CS_SGCTRADER_BINANCE_USDM_W_ACCOUNT = 5;
  CS_SGCTRADER_BINANCE_USDM_W_COMMISSION = 20;
  CS_SGCTRADER_BINANCE_USDM_W_CANCEL = 1;
  CS_SGCTRADER_BINANCE_USDM_W_CANCEL_ALL = 1;
  CS_SGCTRADER_BINANCE_USDM_W_QUERY_ORDER = 1;
  { GET /fapi/v1/userTrades with orderId }
  CS_SGCTRADER_BINANCE_USDM_W_USER_TRADES = 5;
  CS_SGCTRADER_BINANCE_USDM_W_LEVERAGE = 1;
  CS_SGCTRADER_BINANCE_USDM_W_MARGIN_TYPE = 1;
  CS_SGCTRADER_BINANCE_USDM_W_TIME = 1;
  { inbound channels of /market; /public and /private use those of the spot
    adapter (pub, pubconn, priv, privconn) }
  CS_SGCTRADER_BINANCE_USDM_CH_MARKET = 'mkt';
  CS_SGCTRADER_BINANCE_USDM_CH_MARKET_CONN = 'mktconn';
  { conn item of a serverShutdown notice of the component }
  CS_SGCTRADER_BINANCE_USDM_CONN_SHUTDOWN = 'shutdown';

type
  TsgcTraderBroker_BinanceUSDM = class(TsgcTraderBroker)
  private type
    TStreamEntry = record
      Symbol: string;
      Stream: TsgcTraderStream;
      Endpoint: TsgcTraderBinanceFuturesEndpoint;
      { handed to the component of its endpoint, which replays it after a
        reconnect }
      Sent: Boolean;
    end;

    { owns one client and its API component, one per endpoint; its socket
      events reach the engine only while its generation is the current one
      of its endpoint, so a stopped or replaced client cannot report into a
      newer connection (events: socket threads; the rest: engine worker or
      destructor) }
    TSink = class
    private
      FBroker: TsgcTraderBroker_BinanceUSDM;
      FWS: TsgcWSAPI_Binance_Futures;
      FClient: TsgcWebSocketClient;
      FEndpoint: TsgcTraderBinanceFuturesEndpoint;
      FSlot: Integer;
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
      procedure OnServerShutdown(Sender: TObject; const aConnection: string;
        aTime: Int64);
      procedure OnBeforeWatchDog(Sender: TObject; var Handled: Boolean);
    public
      destructor Destroy; override;
    end;
  private
    FCredLock: TCriticalSection;
    FApiKey: string;
    FApiSecret: string;
    FTestNet: Boolean;
    { engine worker: the current sink of each endpoint }
    FSinks: array [TsgcTraderBinanceFuturesEndpoint] of TSink;
    { stopped sinks, freed once their stop has completed (DoTick) or by
      the destructor }
    FRetired: TsgcTraderRetiredSinks;
    FOfflineSinks: Boolean;
    { connection generation of each endpoint: the engine worker changes it
      with TInterlocked, the socket threads read it }
    FGens: array [TsgcTraderBinanceFuturesEndpoint, 0 .. 1] of Integer;
    { make before break rotation of each endpoint and its new connection
      while one runs (engine worker only) }
    FRot: array [TsgcTraderBinanceFuturesEndpoint] of TsgcTraderBinanceRotation;
    FNext: array [TsgcTraderBinanceFuturesEndpoint] of TSink;
    { engine worker only }
    FUp: array [TsgcTraderBinanceFuturesEndpoint] of Boolean;
    { engine worker only: local time of the latest data item of the current
      connection of each endpoint, or of its up; moved on while the endpoint
      is not watched (down, rotating, no stream that must deliver) }
    FLastDataMs: array [TsgcTraderBinanceFuturesEndpoint] of Int64;
    { engine worker only: silence reconnects of each endpoint since its
      latest data item; above 0 the endpoint stays watched while its new
      connection has not reported up (a connect can hang without any
      outcome), and each one doubles the window; an unplanned down of
      /market arms it with 1, its WatchDog reconnect can hang too }
    FSilentDrops: array [TsgcTraderBinanceFuturesEndpoint] of Integer;
    { engine worker only: the market streams were reported dead
      (NotifyPublicDegraded) and not back yet }
    FMarketDegraded: Boolean;
    FStreams: TDictionary<string, TStreamEntry>;
    { account fee rates by native symbol: [maker, taker] once read, empty
      while the request runs (engine thread) }
    FFees: TDictionary<string, TArray<TsgcTraderDecimal>>;
    FMarkets: TList<TsgcTraderBinanceMarket>;
    FDepth: TsgcTraderBinanceFuturesDepthUpdate;
    FPacers: array [TsgcTraderBinanceFuturesEndpoint] of TsgcTraderStreamPacer;
    FInSendPending: Boolean;
    { engine worker only: when the next periodic server time sync is due,
      and whether /public was up since Start (a later up is a reconnect) }
    FTimeSyncDue: Int64;
    FPublicSeen: Boolean;
    { engine worker only: the trades applied (order id:trade id) and the
      quantity they add up to per order id, from the push or from
      GET /fapi/v1/userTrades }
    FFillIds: TDictionary<string, Boolean>;
    FFillQty: TDictionary<string, TsgcTraderDecimal>;
    procedure DoLoadFees(const aSymbol, aNative: string);
    { engine worker: a trade is applied once, whatever path brings it }
    procedure DoApplyFillOnce(const aFill: TsgcTraderFill);
    { engine worker: an order answer over REST shows a filled quantity above
      the applied fills, so its trades are read over REST }
    procedure DoCheckFills(const aOrder: TsgcTraderOrder);
    procedure DoFetchFills(const aOrder: TsgcTraderOrder);
    procedure DoApplyAccountFees(var aList: TArray<TsgcTraderInstrument>);
    function DoWeight(aWeight: Integer): TsgcTraderRateCost;
    function DoSignedParams(const aParams: string): string;
    function DoFetchOnce(aClient: TObject; const aKey, aMethod, aPath,
      aParams: string; aSigned: Boolean): string;
    function DoFetch(aClient: TObject; const aKey, aMethod, aPath,
      aParams: string; aSigned, aRetryTimestamp: Boolean): string;
    procedure DoSyncServerTime(aClient: TObject);
    procedure DoRequestTimeSync;
    { engine worker: DoRequestTimeSync now and the next one in 30 minutes }
    procedure DoScheduleTimeSync;
    function DoVenueError(E: Exception;
      out aError: TsgcTraderBinanceError): Boolean;
    function DoErrorText(E: Exception): string;
    procedure DoPenalize(E: Exception);
    function DoRestError(const aWhat, aSymbol: string): TsgcTraderRestError;
    { True: the venue answered with a definite refusal (4xx) or the request
      was never sent; False: its outcome is unknown }
    function DoIsDefinite(E: Exception): Boolean;
    procedure DoOrderError(const aClientOrderId, aSymbol: string; E: Exception);
    procedure DoCandlePage(const aSymbol, aNative: string;
      aInterval: TsgcTraderInterval; aEndTime: Int64; aRemaining: Integer);
    procedure DoCancelAllVenueSend(const aGroupSymbol: string;
      const aIds: TArray<string>);
    procedure DoRequestFunding(const aSymbol: string);
    { engine worker: the stored position of aSymbol with a new leverage
      (aLeverage > 0) or margin mode (aSetMode), when there is one }
    procedure DoUpdatePosition(const aSymbol: string; aLeverage: Integer;
      aSetMode: Boolean; aMode: TsgcTraderMarginMode);
    function DoCreateSink(aEndpoint: TsgcTraderBinanceFuturesEndpoint;
      aSlot: Integer): TSink;
    procedure DoRetireSink(aSink: TSink);
    procedure DoRetire(aEndpoint: TsgcTraderBinanceFuturesEndpoint);
    procedure DoStartRotation(aEndpoint: TsgcTraderBinanceFuturesEndpoint;
      const aReason: string);
    procedure DoSubscribeNext(aEndpoint: TsgcTraderBinanceFuturesEndpoint);
    procedure DoHandleNext(aEndpoint: TsgcTraderBinanceFuturesEndpoint;
      aConn: Boolean; const aRaw: string);
    procedure DoTrySwitch(aEndpoint: TsgcTraderBinanceFuturesEndpoint);
    procedure DoSwitch(aEndpoint: TsgcTraderBinanceFuturesEndpoint);
    procedure DoAbandon(aEndpoint: TsgcTraderBinanceFuturesEndpoint;
      const aReason: string);
    procedure DoTickRotation(aEndpoint: TsgcTraderBinanceFuturesEndpoint;
      aNowMs: Int64);
    { the silence after which an up endpoint counts as dead, 0 when it may
      stay quiet while it is alive }
    function DoSilentAfterMs(aEndpoint
      : TsgcTraderBinanceFuturesEndpoint): Int64;
    procedure DoTickSilent(aEndpoint: TsgcTraderBinanceFuturesEndpoint;
      aNowMs: Int64);
    { engine worker: the endpoint delivers again, or nothing must stream on
      it any more }
    procedure DoSilentRecovered(aEndpoint: TsgcTraderBinanceFuturesEndpoint);
    function DoCheckAuth(const aText: string): Boolean;
    procedure DoConnect(aEndpoint: TsgcTraderBinanceFuturesEndpoint);
    { socket threads, through a current sink: they only queue }
    procedure DoSocketPush(const aChannel, aRaw: string; aCritical: Boolean);
    { engine worker }
    function DoMarketOf(const aRoute: TsgcTraderBinanceFuturesRoute;
      out aMarket: TsgcTraderBinanceMarket): Boolean;
    procedure DoSendPending(aEndpoint: TsgcTraderBinanceFuturesEndpoint);
    function DoMakePacedSend(aEndpoint: TsgcTraderBinanceFuturesEndpoint)
      : TsgcTraderStreamSend;
    procedure DoPacedSend(aEndpoint: TsgcTraderBinanceFuturesEndpoint;
      aSubscribe: Boolean; const aNames: TArray<string>);
    procedure DoHandleMarketData(aEndpoint: TsgcTraderBinanceFuturesEndpoint;
      const aRaw: string);
    procedure DoHandlePrivate(const aRaw: string);
    procedure DoHandleConn(aEndpoint: TsgcTraderBinanceFuturesEndpoint;
      const aRaw: string);
    procedure DoPrivateDown(const aReason: string);
    procedure DoApplyAccountUpdate(const aUpdate
      : TsgcTraderBinanceFuturesAccountUpdate);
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
    { query by client order id; aAfterCancel True: the reconcile of a cancel
      answered with unknown order, a final answer is reported as info }
    procedure DoQueryByClientId(const aOrder: TsgcTraderOrder;
      aAfterCancel: Boolean);
    { engine worker: a cancel answered with -2011 or -2013 }
    procedure DoCancelUnknown(const aClientOrderId, aReason: string);
    { engine worker: the reconcile query of DoCancelUnknown answered -2013 }
    procedure DoCancelNotFound(const aClientOrderId, aSymbol: string);
    procedure DoSetLeverage(const aSymbol: string; aLeverage: Integer);
      override;
    procedure DoSetMarginMode(const aSymbol: string;
      aMode: TsgcTraderMarginMode); override;
    procedure DoResyncBook(const aSymbol: string); override;
    function DoSequencePolicy(const aSymbol: string)
      : TsgcTraderBookSeqPolicy; override;
  public
    constructor Create(const aBrokerId, aProfile: string;
      const aTimeSource: TsgcTraderTimeSource = nil);
    destructor Destroy; override;
    { market, limit, limit maker, stops and take profits (TsgcTraderOrderType
      has no trailing stop) }
    function SupportedOrderKinds: TsgcTraderOrderKinds; override;
    { owner thread, before Start: the API key and secret of the account;
      HasCredentials is True when both are set }
    procedure SetCredentials(const aApiKey, aApiSecret: string);
    { owner thread, before Start: testnet.binancefuture.com instead of
      fapi.binance.com }
    property TestNet: Boolean read FTestNet write FTestNet;
    { QA: with Offline, a silence reconnect still makes the components
      of the new connection and never starts them (no network), so a
      retired sink is stopped and freed as on a live connection }
    property OfflineSinks: Boolean read FOfflineSinks write FOfflineSinks;
  end;

  { the parameters of POST /fapi/v1/order without timestamp and recvWindow:
    symbol, side, type (MARKET or LIMIT), timeInForce (LIMIT only: GTC,
    IOC, FOK, GTX for post only), quantity (base units), price (limit),
    reduceOnly=true, newClientOrderId and newOrderRespType=RESULT. Raises
    EsgcTraderBroker for an order Binance USD-M cannot place here. }
function sgcTraderBinanceUSDMOrderParams(const aOrder: TsgcTraderOrder;
  const aInstrument: TsgcTraderInstrument): string;
{ the parameters of PUT /fapi/v1/order (limit orders only): symbol,
  origClientOrderId, side, quantity and price; a zero aNewPrice or aNewQty
  keeps the value of aOrder }
function sgcTraderBinanceUSDMAmendParams(const aOrder: TsgcTraderOrder;
  const aInstrument: TsgcTraderInstrument;
  const aNewPrice, aNewQty: TsgcTraderDecimal): string;
{ the request weight of GET /fapi/v1/klines for aLimit candles }
function sgcTraderBinanceUSDMKlinesWeight(aLimit: Integer): Integer;
{ ISOLATED or CROSSED }
function sgcTraderBinanceUSDMMarginTypeName
  (aMode: TsgcTraderMarginMode): string;
{ syncs the buckets "weight", "orders10s" and "orders1m" of aLimiter with
  X-MBX-USED-WEIGHT-1M, X-MBX-ORDER-COUNT-10S and X-MBX-ORDER-COUNT-1M of a
  REST answer ("Name: value" or "Name=value" lines, names in any case);
  returns how many buckets it synced }
{ the streams of a subscription: sgcTraderBinanceStreamName (depth@100ms,
  aggTrade, kline_<interval>, ticker) plus <native lower case>@markPrice@1s
  for stTicker }
function sgcTraderBinanceUSDMStreamNames(const aNativeSymbol: string;
  aStream: TsgcTraderStream; aInterval: TsgcTraderInterval): TArray<string>;
function sgcTraderBinanceUSDMSyncRateLimits(aLimiter: TsgcTraderRateLimiter;
  aHeaders: TStrings): Integer;

implementation

uses
  // sgc
  sgcWebSocket_Client_Base, sgcWebSocket_API_Binance;

const
  CS_SIDE: array [TsgcTraderSide] of string = ('BUY', 'SELL');
  { longest wait of the destructor for a start or stop thread of a client }
  CS_SGCTRADER_BINANCE_USDM_QUIESCE_MS = 30000;
  CS_ENDPOINT_NAME: array [TsgcTraderBinanceFuturesEndpoint] of string = ('',
    'book streams', 'market streams', 'user data stream');

type
  TsgcTraderBinanceUSDMWS = class(TsgcWSAPI_Binance_Futures)
  public
    property NotifyEvents;
  end;

  { the client of a sink: TsgcTraderWSClient tracks its start and stop
    requests }
  TsgcTraderBinanceUSDMClient = class(TsgcTraderWSClient)
  end;

  TsgcTraderBinanceUSDMLevels = array [0 .. $FFFFFF] of TsgcTraderBookLevel;
  PsgcTraderBinanceUSDMLevels = ^TsgcTraderBinanceUSDMLevels;

  { exposes the signed and public requests of the sgcWebSockets client
    with exact parameter strings; aPath is the full path (/fapi/...) }
  TsgcTraderBinanceUSDMRestClient = class(TsgcHTTP_API_Binance_Futures_Rest)
  public
    function Send(const aMethod, aPath, aParams: string;
      aSigned: Boolean): string;
  end;

function TsgcTraderBinanceUSDMRestClient.Send(const aMethod, aPath,
  aParams: string; aSigned: Boolean): string;
var
  vPath: string;
begin
  // ... the endpoint base of the component already ends in /fapi
  vPath := aPath;
  if Copy(vPath, 1, 5) = '/fapi' then
    vPath := Copy(vPath, 6, MaxInt);
  if not aSigned then
    Result := DoHTTP_GET(vPath, aParams)
  else if aMethod = 'POST' then
    Result := DoHTTP_POST_HMAC256(vPath, aParams, True)
  else if aMethod = 'PUT' then
    Result := DoHTTP_PUT_HMAC256(vPath, aParams, True)
  else if aMethod = 'DELETE' then
    Result := DoHTTP_DELETE_HMAC256(vPath, aParams)
  else
    Result := DoHTTP_GET_HMAC256(vPath, aParams);
end;

function sgcTraderBinanceUSDMOrderParams(const aOrder: TsgcTraderOrder;
  const aInstrument: TsgcTraderInstrument): string;
const
  CS_TIF: array [TsgcTraderTimeInForce] of string = ('GTC', 'IOC',
    'FOK', 'GTX');
begin
  if aOrder.Qty.Sign <= 0 then
    raise EsgcTraderBroker.Create('The quantity must be positive');
  if (aOrder.ClientOrderId = '') or
    (Length(aOrder.ClientOrderId) > CS_SGCTRADER_BINANCE_USDM_CLIENT_ID_LEN)
  then
    raise EsgcTraderBroker.Create('Invalid client order id ' +
      aOrder.ClientOrderId);
  Result := 'symbol=' + aInstrument.NativeSymbol + '&side=' +
    CS_SIDE[aOrder.Side];
  case aOrder.OrderType of
    totMarket:
      Result := Result + '&type=MARKET&quantity=' + aOrder.Qty.ToString;
    totLimit:
      begin
        if aOrder.Price.Sign <= 0 then
          raise EsgcTraderBroker.Create('The limit price must be positive');
        Result := Result + '&type=LIMIT&timeInForce=' +
          CS_TIF[aOrder.TimeInForce] + '&quantity=' + aOrder.Qty.ToString +
          '&price=' + aOrder.Price.ToString;
      end;
  else
    raise EsgcTraderBroker.Create
      ('Only market and limit orders are available on Binance USD-M');
  end;
  if aOrder.ReduceOnly then
    Result := Result + '&reduceOnly=true';
  Result := Result + '&newClientOrderId=' + aOrder.ClientOrderId +
    '&newOrderRespType=RESULT';
end;

function sgcTraderBinanceUSDMAmendParams(const aOrder: TsgcTraderOrder;
  const aInstrument: TsgcTraderInstrument;
  const aNewPrice, aNewQty: TsgcTraderDecimal): string;
var
  vPrice, vQty: TsgcTraderDecimal;
begin
  if aOrder.OrderType <> totLimit then
    raise EsgcTraderBroker.Create
      ('Only limit orders can be amended on Binance USD-M');
  vPrice := aNewPrice;
  if vPrice.Sign <= 0 then
    vPrice := aOrder.Price;
  vQty := aNewQty;
  if vQty.Sign <= 0 then
    vQty := aOrder.Qty;
  if (vPrice.Sign <= 0) or (vQty.Sign <= 0) then
    raise EsgcTraderBroker.Create
      ('The amended price and quantity must be positive');
  Result := 'symbol=' + aInstrument.NativeSymbol + '&origClientOrderId=' +
    aOrder.ClientOrderId + '&side=' + CS_SIDE[aOrder.Side] + '&quantity=' +
    vQty.ToString + '&price=' + vPrice.ToString;
end;

function sgcTraderBinanceUSDMKlinesWeight(aLimit: Integer): Integer;
begin
  if aLimit < 100 then
    Result := 1
  else if aLimit < 500 then
    Result := 2
  else if aLimit <= 1000 then
    Result := 5
  else
    Result := 10;
end;

function sgcTraderBinanceUSDMMarginTypeName
  (aMode: TsgcTraderMarginMode): string;
begin
  if aMode = tmmIsolated then
    Result := 'ISOLATED'
  else
    Result := 'CROSSED';
end;

function sgcTraderBinanceUSDMSyncRateLimits(aLimiter: TsgcTraderRateLimiter;
  aHeaders: TStrings): Integer;
var
  i, j, vUsed: Integer;
  vLine, vName, vBucket: string;
begin
  Result := 0;
  if (aLimiter = nil) or (aHeaders = nil) then
    Exit;
  for i := 0 to aHeaders.Count - 1 do
  begin
    vLine := aHeaders[i];
    j := Pos(':', vLine);
    if j = 0 then
      j := Pos('=', vLine);
    if j = 0 then
      Continue;
    vName := UpperCase(Trim(Copy(vLine, 1, j - 1)));
    if vName = 'X-MBX-USED-WEIGHT-1M' then
      vBucket := CS_SGCTRADER_BINANCE_BUCKET_WEIGHT
    else if vName = 'X-MBX-ORDER-COUNT-10S' then
      vBucket := CS_SGCTRADER_BINANCE_BUCKET_ORDERS_10S
    else if vName = 'X-MBX-ORDER-COUNT-1M' then
      vBucket := CS_SGCTRADER_BINANCE_BUCKET_ORDERS_1M
    else
      Continue;
    if not TryStrToInt(Trim(Copy(vLine, j + 1, MaxInt)), vUsed) then
      Continue;
    aLimiter.Sync(vBucket, vUsed);
    Inc(Result);
  end;
end;

function sgcTraderBinanceUSDMStreamNames(const aNativeSymbol: string;
  aStream: TsgcTraderStream; aInterval: TsgcTraderInterval): TArray<string>;
begin
  Result := [sgcTraderBinanceStreamName(aNativeSymbol, aStream, aInterval)];
  // ... the futures 24hrTicker has no bid and ask: @bookTicker (/public)
  if aStream = stTicker then
    Result := Result + [LowerCase(aNativeSymbol) + '@markPrice@1s',
      LowerCase(aNativeSymbol) + '@bookTicker'];
end;

{ TsgcTraderBroker_BinanceUSDM.TSink }

destructor TsgcTraderBroker_BinanceUSDM.TSink.Destroy;
begin
  if FClient <> nil then
  begin
    FClient.WatchDog.Enabled := False;
    // ... a start or stop thread may still be queued or connecting
    TsgcTraderWSClient(FClient).WaitIdle(CS_SGCTRADER_BINANCE_USDM_QUIESCE_MS);
    // ... the last one has left the critical section of the component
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
  if FWS <> nil then
    FWS.OnBinanceServerShutdown := nil;
  try
    FreeAndNil(FWS);
    FreeAndNil(FClient);
  except
    // ... stopping: nothing left to report to
  end;
  inherited;
end;

function TsgcTraderBroker_BinanceUSDM.TSink.DoCurrent: Boolean;
begin
  // ... an aligned Integer read is atomic
  Result := FGeneration = FBroker.FGens[FEndpoint, FSlot];
end;

procedure TsgcTraderBroker_BinanceUSDM.TSink.DoPush(const aChannel,
  aRaw: string);
begin
  if DoCurrent then
    FBroker.DoSocketPush(aChannel, aRaw, FEndpoint = bfpPrivate);
end;

procedure TsgcTraderBroker_BinanceUSDM.TSink.DoStart;
begin
  TsgcTraderWSClient(FClient).Request(True);
end;

procedure TsgcTraderBroker_BinanceUSDM.TSink.DoStop;
begin
  TsgcTraderWSClient(FClient).Request(False);
end;

function TsgcTraderBroker_BinanceUSDM.TSink.DoStopped: Boolean;
begin
  // ... Active reads the connection pointer of the client, it does not
  // ... touch the socket
  Result := (FClient = nil) or (TsgcTraderWSClient(FClient).Idle and
    not FClient.Active);
end;

procedure TsgcTraderBroker_BinanceUSDM.TSink.OnConnect
  (Connection: TsgcWSConnection);
begin
  if DoCurrent then
    DoPush(FConnChannel, CS_SGCTRADER_BINANCE_CONN_UP)
  else
    // ... a start that ran after the stop of a retired client: close it
    DoStop;
end;

procedure TsgcTraderBroker_BinanceUSDM.TSink.OnDisconnect
  (Connection: TsgcWSConnection; Code: Integer);
begin
  DoPush(FConnChannel, CS_SGCTRADER_BINANCE_CONN_DOWN);
end;

procedure TsgcTraderBroker_BinanceUSDM.TSink.OnMessage
  (Connection: TsgcWSConnection; const Text: string);
begin
  DoPush(FDataChannel, Text);
end;

procedure TsgcTraderBroker_BinanceUSDM.TSink.OnError
  (Connection: TsgcWSConnection; const Error: string);
begin
  DoPush(FConnChannel, CS_SGCTRADER_BINANCE_CONN_ERROR + Error);
end;

procedure TsgcTraderBroker_BinanceUSDM.TSink.OnException
  (Connection: TsgcWSConnection; E: Exception);
begin
  // ... a failed connect arrives here (no connection, no OnError)
  // ... a graceful close of the venue is a disconnect, not an error
  DoPush(FConnChannel, sgcTraderSocketExceptionItem(E,
    CS_SGCTRADER_BINANCE_CONN_ERROR, CS_SGCTRADER_BINANCE_CONN_CLOSED));
end;

procedure TsgcTraderBroker_BinanceUSDM.TSink.OnServerShutdown(Sender: TObject;
  const aConnection: string; aTime: Int64);
begin
  // ... the adapter rotates the connection, make before break
  DoPush(FConnChannel, CS_SGCTRADER_BINANCE_USDM_CONN_SHUTDOWN);
end;

procedure TsgcTraderBroker_BinanceUSDM.TSink.OnBeforeWatchDog(Sender: TObject;
  var Handled: Boolean);
begin
  // ... the WatchDog keeps its timer and attempts; its start goes through
  // ... DoStart so the destructor knows about the thread
  Handled := True;
  if DoCurrent and not FClient.Active then
    DoStart;
end;

{ TsgcTraderBroker_BinanceUSDM }

constructor TsgcTraderBroker_BinanceUSDM.Create(const aBrokerId,
  aProfile: string; const aTimeSource: TsgcTraderTimeSource);
var
  vEndpoint: TsgcTraderBinanceFuturesEndpoint;
begin
  inherited Create(aBrokerId, aProfile, aTimeSource);
  FCredLock := TCriticalSection.Create;
  SetCapabilities([bcLinearPerp, bcAmend, bcTestnet, bcLeverage, bcMarginMode],
    CS_SGCTRADER_BINANCE_USDM_CLIENT_ID_LEN);
  RateLimiter.AddBucket(CS_SGCTRADER_BINANCE_BUCKET_WEIGHT, 2400, 60000);
  RateLimiter.AddBucket(CS_SGCTRADER_BINANCE_BUCKET_ORDERS_10S, 300, 10000);
  RateLimiter.AddBucket(CS_SGCTRADER_BINANCE_BUCKET_ORDERS_1M, 1200, 60000);
  FStreams := TDictionary<string, TStreamEntry>.Create;
  FFees := TDictionary < string, TArray < TsgcTraderDecimal >>.Create;
  for vEndpoint := Low(TsgcTraderBinanceFuturesEndpoint)
    to High(TsgcTraderBinanceFuturesEndpoint) do
    FPacers[vEndpoint] := TsgcTraderStreamPacer.Create
      (CS_SGCTRADER_BINANCE_USDM_WS_MAX_MESSAGES,
      CS_SGCTRADER_BINANCE_WS_WINDOW_MS, CS_SGCTRADER_BINANCE_WS_BATCH,
      DoMakePacedSend(vEndpoint), function: Int64
      begin
        Result := Int64(TThread.GetTickCount64);
      end);
  FMarkets := TList<TsgcTraderBinanceMarket>.Create;
  FRetired := TsgcTraderRetiredSinks.Create;
  for vEndpoint := Low(TsgcTraderBinanceFuturesEndpoint)
    to High(TsgcTraderBinanceFuturesEndpoint) do
    FRot[vEndpoint] := TsgcTraderBinanceRotation.Create;
  FDepth.Init(CS_SGCTRADER_BINANCE_DEPTH_CAPACITY);
  FFillIds := TDictionary<string, Boolean>.Create;
  FFillQty := TDictionary<string, TsgcTraderDecimal>.Create;
end;

destructor TsgcTraderBroker_BinanceUSDM.Destroy;
var
  vEndpoint: TsgcTraderBinanceFuturesEndpoint;
begin
  inherited;
  // ... Stop (inherited) retires them on the engine worker; a broker that was
  // ... never started may still hold some. Freeing a retired sink waits for
  // ... the start and stop threads of its client
  for vEndpoint := High(TsgcTraderBinanceFuturesEndpoint)
    downto Low(TsgcTraderBinanceFuturesEndpoint) do
  begin
    DoRetire(vEndpoint);
    if FNext[vEndpoint] <> nil then
    begin
      DoRetireSink(FNext[vEndpoint]);
      FNext[vEndpoint] := nil;
    end;
  end;
  FRetired.Free;
  FMarkets.Free;
  FStreams.Free;
  FFees.Free;
  FFillQty.Free;
  FFillIds.Free;
  for vEndpoint := Low(TsgcTraderBinanceFuturesEndpoint)
    to High(TsgcTraderBinanceFuturesEndpoint) do
  begin
    FPacers[vEndpoint].Free;
    FRot[vEndpoint].Free;
  end;
  FCredLock.Free;
end;

procedure TsgcTraderBroker_BinanceUSDM.SetCredentials(const aApiKey,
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

function TsgcTraderBroker_BinanceUSDM.DoWeight(aWeight: Integer)
  : TsgcTraderRateCost;
begin
  Result := TsgcTraderRateCost.Create
    (CS_SGCTRADER_BINANCE_BUCKET_WEIGHT, aWeight);
end;

function TsgcTraderBroker_BinanceUSDM.DoSignedParams(const aParams
  : string): string;
begin
  Result := aParams;
  if Result <> '' then
    Result := Result + '&';
  Result := Result + 'timestamp=' + IntToStr(Clock.ServerNow) + '&recvWindow=' +
    IntToStr(CS_SGCTRADER_BINANCE_RECV_WINDOW);
end;

function TsgcTraderBroker_BinanceUSDM.DoFetchOnce(aClient: TObject;
const aKey, aMethod, aPath, aParams: string; aSigned: Boolean): string;
var
  vMethod, vPath, vParams: string;
begin
  vMethod := aMethod;
  vPath := aPath;
  vParams := aParams;
  Result := FetchRest(aClient, aKey, function(aRestClient: TObject): string
    var
      vSend: string;
    begin
      vSend := vParams;
      if aSigned then
        vSend := DoSignedParams(vSend);
      try
        try
          Result := TsgcTraderBinanceUSDMRestClient(aRestClient).Send(vMethod,
            vPath, vSend, aSigned);
        finally
          // ... the used weight and order counts of the venue, also on an
          // ... HTTP error
          sgcTraderBinanceUSDMSyncRateLimits(RateLimiter,
            TsgcTraderBinanceUSDMRestClient(aRestClient).LastResponseHeaders);
        end;
      except
        on E: EsgcHTTPAPIProtocolException do
          raise EsgcTraderBrokerHttp.Create(E.ErrorCode, E.RetryAfterMs,
            E.ErrorMessage);
      end;
    end);
end;

function TsgcTraderBroker_BinanceUSDM.DoFetch(aClient: TObject;
const aKey, aMethod, aPath, aParams: string;
aSigned, aRetryTimestamp: Boolean): string;
var
  vRetry: Boolean;
  vError: TsgcTraderBinanceError;
begin
  Result := '';
  vRetry := False;
  try
    Result := DoFetchOnce(aClient, aKey, aMethod, aPath, aParams, aSigned);
  except
    on E: EsgcTraderBrokerHttp do
    begin
      if not(aRetryTimestamp and DoVenueError(E, vError) and
        (vError.reason = berTimestamp)) then
        raise;
      vRetry := True;
    end;
  end;
  if vRetry then
  begin
    DoSyncServerTime(aClient);
    Result := DoFetchOnce(aClient, aKey, aMethod, aPath, aParams, aSigned);
  end;
end;

procedure TsgcTraderBroker_BinanceUSDM.DoSyncServerTime(aClient: TObject);
var
  vSend, vRecv: Int64;
  vWait: Integer;
  vBody: string;
begin
  // ... local accounting of the extra request, never blocks
  RateLimiter.TryAcquire([DoWeight(CS_SGCTRADER_BINANCE_USDM_W_TIME)], vWait);
  vSend := Clock.LocalNow;
  vBody := DoFetchOnce(aClient, 'GET /fapi/v1/time', 'GET', '/fapi/v1/time',
    '', False);
  vRecv := Clock.LocalNow;
  NotifyServerTime(vSend, sgcTraderBinanceParseServerTime(vBody), vRecv);
end;

procedure TsgcTraderBroker_BinanceUSDM.DoScheduleTimeSync;
begin
  // ... public market data has no signed request whose -1021 would sync the
  // ... clock, and the latency of the exchange event times needs the offset
  FTimeSyncDue := Clock.LocalNow + CS_SGCTRADER_BINANCE_TIME_RESYNC_MS;
  DoRequestTimeSync;
end;

procedure TsgcTraderBroker_BinanceUSDM.DoRequestTimeSync;
begin
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoWeight(CS_SGCTRADER_BINANCE_USDM_W_TIME)], procedure(aClient: TObject)
    begin
      DoSyncServerTime(aClient);
    end, DoRestError('Server time', '')));
end;

function TsgcTraderBroker_BinanceUSDM.DoVenueError(E: Exception;
out aError: TsgcTraderBinanceError): Boolean;
begin
  Result := (E is EsgcTraderBrokerHttp) and sgcTraderBinanceFuturesParseError
    (EsgcTraderBrokerHttp(E).Body, aError);
end;

function TsgcTraderBroker_BinanceUSDM.DoErrorText(E: Exception): string;
var
  vError: TsgcTraderBinanceError;
begin
  if E is EsgcTraderBrokerHttp then
  begin
    Result := 'HTTP ' + IntToStr(EsgcTraderBrokerHttp(E).Status);
    if DoVenueError(E, vError) then
      Result := Result + ' ' + IntToStr(vError.Code) + ' ' + vError.Msg;
  end
  else
    Result := E.Message;
end;

procedure TsgcTraderBroker_BinanceUSDM.DoPenalize(E: Exception);
begin
  if E is EsgcTraderBrokerHttp then
    PenalizeHttp(EsgcTraderBrokerHttp(E).Status, EsgcTraderBrokerHttp(E)
      .RetryAfterMs);
end;

function TsgcTraderBroker_BinanceUSDM.DoRestError(const aWhat, aSymbol: string)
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

function TsgcTraderBroker_BinanceUSDM.DoIsDefinite(E: Exception): Boolean;
var
  vStatus: Integer;
begin
  if E is EsgcTraderBrokerHttp then
  begin
    vStatus := EsgcTraderBrokerHttp(E).Status;
    Result := (vStatus >= 400) and (vStatus < 500);
  end
  else
    // ... rate limit wait timed out, broker stopped: never sent
    Result := E is EsgcTraderBroker;
end;

procedure TsgcTraderBroker_BinanceUSDM.DoOrderError(const aClientOrderId,
  aSymbol: string; E: Exception);
var
  vId, vReason: string;
  vError: TsgcTraderBinanceError;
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
  if DoVenueError(E, vError) and (vError.reason = berTimestamp) then
    DoRequestTimeSync;
  PostCommand(procedure
    begin
      ApplyOrderReject(vId, vReason);
    end);
end;

function TsgcTraderBroker_BinanceUSDM.DoCreateSink
  (aEndpoint: TsgcTraderBinanceFuturesEndpoint; aSlot: Integer): TSink;
var
  vClient: TsgcTraderBinanceUSDMClient;
  vWS: TsgcTraderBinanceUSDMWS;
begin
  Result := TSink.Create;
  try
    Result.FBroker := Self;
    Result.FEndpoint := aEndpoint;
    // ... from here on the events of the earlier sinks of the endpoint are
    // ... stale
    Result.FSlot := aSlot;
    Result.FGeneration := TInterlocked.Increment(FGens[aEndpoint, aSlot]);
    case aEndpoint of
      bfpPublic:
        begin
          Result.FConnChannel := CS_SGCTRADER_BINANCE_CH_PUBLIC_CONN;
          Result.FDataChannel := CS_SGCTRADER_BINANCE_CH_PUBLIC;
        end;
      bfpMarket:
        begin
          Result.FConnChannel := CS_SGCTRADER_BINANCE_USDM_CH_MARKET_CONN;
          Result.FDataChannel := CS_SGCTRADER_BINANCE_USDM_CH_MARKET;
        end;
    else
      begin
        Result.FConnChannel := CS_SGCTRADER_BINANCE_CH_PRIVATE_CONN;
        Result.FDataChannel := CS_SGCTRADER_BINANCE_CH_PRIVATE;
      end;
    end;
    Result.FConnChannel := TsgcTraderBinanceRotation.SlotChannel
      (Result.FConnChannel, aSlot);
    Result.FDataChannel := TsgcTraderBinanceRotation.SlotChannel
      (Result.FDataChannel, aSlot);
    vClient := TsgcTraderBinanceUSDMClient.Create(nil);
    Result.FClient := vClient;
    vWS := TsgcTraderBinanceUSDMWS.Create(nil);
    Result.FWS := vWS;
    vClient.NotifyEvents := neNoSync;
    vClient.TLSOptions.IOHandler := iohSChannel;
    sgcTraderSetConnectTimeouts(vClient);
    sgcTraderBinanceSetWatchDog(vClient.WatchDog);
    vWS.NotifyEvents := neNoSync;
    vWS.FuturesContracts := bfcUSDT;
    vWS.Binance.UseCombinedStreams := True;
    vWS.Binance.Resubscribe := True;
    // ... the adapter batches and paces its frames (FPacers): the component
    // ... must not pace them again by sleeping on the engine worker
    vWS.Throttle.PaceBatch := False;
    vWS.Binance.TestNet := FTestNet;
    // ... the adapter rotates the stream connections itself, make before
    // ... break; the user data stream reconnects at once on serverShutdown
    vWS.Binance.ReconnectOnServerShutdown := aEndpoint = bfpPrivate;
    vWS.Binance.MaxConnectionAge := 0;
    // ... the component routes its connection to one path
    if aEndpoint = bfpMarket then
      vWS.Binance.FuturesStreamEndpoint := bfseMarket
    else
      vWS.Binance.FuturesStreamEndpoint := bfsePublic;
    if aEndpoint = bfpPrivate then
    begin
      FCredLock.Enter;
      try
        vWS.Binance.ApiKey := FApiKey;
        vWS.Binance.ApiSecret := FApiSecret;
      finally
        FCredLock.Leave;
      end;
      // ... the component asks for the listenKey before it connects and
      // ... connects to /private with it
      vWS.Binance.UserStream := True;
    end
    else
      vWS.Binance.UserStream := False;
    vWS.OnBinanceServerShutdown := Result.OnServerShutdown;
    vClient.OnConnect := Result.OnConnect;
    vClient.OnDisconnect := Result.OnDisconnect;
    vClient.OnMessage := Result.OnMessage;
    vClient.OnError := Result.OnError;
    vClient.OnException := Result.OnException;
    vClient.OnBeforeWatchDog := Result.OnBeforeWatchDog;
    vWS.Client := vClient;
  except
    Result.Free;
    raise;
  end;
end;

procedure TsgcTraderBroker_BinanceUSDM.DoRetireSink(aSink: TSink);
begin
  // ... every later event of it is stale
  TInterlocked.Increment(FGens[aSink.FEndpoint, aSink.FSlot]);
  aSink.FClient.WatchDog.Enabled := False;
  // ... returns at once, a thread of the component disconnects
  aSink.DoStop;
  FRetired.Add(aSink, aSink.DoStopped);
end;

procedure TsgcTraderBroker_BinanceUSDM.DoRetire
  (aEndpoint: TsgcTraderBinanceFuturesEndpoint);
var
  vSink: TSink;
begin
  vSink := FSinks[aEndpoint];
  if vSink = nil then
    Exit;
  FSinks[aEndpoint] := nil;
  DoRetireSink(vSink);
end;

procedure TsgcTraderBroker_BinanceUSDM.DoConnect
  (aEndpoint: TsgcTraderBinanceFuturesEndpoint);
begin
  if FSinks[aEndpoint] = nil then
    FSinks[aEndpoint] := DoCreateSink(aEndpoint, FRot[aEndpoint].Slot);
  // ... returns at once: a thread of the component connects and every
  // ... outcome (up, down, shutdown, error) comes back as a conn item
  FSinks[aEndpoint].DoStart;
end;

procedure TsgcTraderBroker_BinanceUSDM.DoSocketPush(const aChannel,
  aRaw: string; aCritical: Boolean);
begin
  PushInbound(aChannel, Clock.LocalNow, aRaw, aCritical);
end;

procedure TsgcTraderBroker_BinanceUSDM.DoConnectPublic;
begin
  DoConnect(bfpPublic);
  DoConnect(bfpMarket);
end;

procedure TsgcTraderBroker_BinanceUSDM.DoConnectPrivate;
begin
  DoConnect(bfpPrivate);
end;

procedure TsgcTraderBroker_BinanceUSDM.DoDisconnect;
var
  vKeys: TArray<string>;
  vEntry: TStreamEntry;
  vEndpoint: TsgcTraderBinanceFuturesEndpoint;
  i: Integer;
begin
  for vEndpoint := High(TsgcTraderBinanceFuturesEndpoint)
    downto Low(TsgcTraderBinanceFuturesEndpoint) do
  begin
    DoRetire(vEndpoint);
    if FNext[vEndpoint] <> nil then
    begin
      DoRetireSink(FNext[vEndpoint]);
      FNext[vEndpoint] := nil;
    end;
    FRot[vEndpoint].Finish(Clock.LocalNow, False);
    FRot[vEndpoint].ConnectedMs := 0;
    FUp[vEndpoint] := False;
    FPacers[vEndpoint].Clear;
    FSilentDrops[vEndpoint] := 0;
  end;
  // ... Stop resets the session inputs, a later Start reports anew
  FMarketDegraded := False;
  // ... a new component holds nothing: every stream is sent again
  vKeys := FStreams.Keys.ToArray;
  for i := 0 to High(vKeys) do
  begin
    vEntry := FStreams[vKeys[i]];
    vEntry.Sent := False;
    FStreams[vKeys[i]] := vEntry;
  end;
end;

procedure TsgcTraderBroker_BinanceUSDM.DoSendPending
  (aEndpoint: TsgcTraderBinanceFuturesEndpoint);
var
  vKeys: TArray<string>;
  vEntry: TStreamEntry;
  vHeld, i: Integer;
begin
  vKeys := FStreams.Keys.ToArray;
  TArray.Sort<string>(vKeys);
  vHeld := 0;
  for i := 0 to High(vKeys) do
  begin
    vEntry := FStreams[vKeys[i]];
    if vEntry.Endpoint <> aEndpoint then
      Continue;
    if vEntry.Sent then
      Inc(vHeld)
    else
      FPacers[aEndpoint].Subscribe(vKeys[i]);
  end;
  // ... a reconnect: the replay frames of the component count against the
  // ... message limit of the connection
  if vHeld > 0 then
    FPacers[aEndpoint].Charge((vHeld + CS_SGCTRADER_BINANCE_REPLAY_BATCH - 1)
      div CS_SGCTRADER_BINANCE_REPLAY_BATCH);
  // ... DoPacedSend leaves the books to the loop below
  FInSendPending := True;
  try
    FPacers[aEndpoint].Flush;
  finally
    FInSendPending := False;
  end;
  // ... only /public carries books: a snapshot of every book on every connect, after the SUBSCRIBE frame
  // ... just sent (or replayed by the component), so the stream is
  // ... buffering when it arrives
  for i := 0 to High(vKeys) do
  begin
    vEntry := FStreams[vKeys[i]];
    if (aEndpoint = bfpPublic) and (vEntry.Stream = stBook) then
      DoResyncBook(vEntry.Symbol);
  end;
end;

function TsgcTraderBroker_BinanceUSDM.DoMakePacedSend
  (aEndpoint: TsgcTraderBinanceFuturesEndpoint): TsgcTraderStreamSend;
begin
  // ... a function of its own, so every closure keeps its own endpoint
  Result := procedure(aSubscribe: Boolean; const aNames: TArray<string>)
    begin
      DoPacedSend(aEndpoint, aSubscribe, aNames);
    end;
end;

procedure TsgcTraderBroker_BinanceUSDM.DoPacedSend
  (aEndpoint: TsgcTraderBinanceFuturesEndpoint; aSubscribe: Boolean;
const aNames: TArray<string>);
var
  vEntry: TStreamEntry;
  i: Integer;
begin
  // ... a name sent while there is no component is queued again by the
  // ... next up (Sent stays False)
  if FSinks[aEndpoint] <> nil then
    try
      if aSubscribe then
        FSinks[aEndpoint].FWS.SubscribeStreams(aNames)
      else
        FSinks[aEndpoint].FWS.UnsubscribeStreams(aNames);
    except
      on E: Exception do
        if aSubscribe then
          ReportMessage(bekError, '', 'Binance USD-M subscribe: ' + E.Message)
        else
          ReportMessage(bekError, '', 'Binance USD-M unsubscribe: ' +
            E.Message);
    end;
  if not aSubscribe then
    Exit;
  for i := 0 to High(aNames) do
  begin
    if not FStreams.TryGetValue(aNames[i], vEntry) then
      Continue;
    // ... held by the component, which replays it after a reconnect
    vEntry.Sent := True;
    FStreams[aNames[i]] := vEntry;
    // ... after the SUBSCRIBE frame, so the stream buffers until the
    // ... snapshot arrives
    if (aEndpoint = bfpPublic) and (vEntry.Stream = stBook) and not FInSendPending
    then
      DoResyncBook(vEntry.Symbol);
  end;
end;

procedure TsgcTraderBroker_BinanceUSDM.DoTick;
var
  vEndpoint: TsgcTraderBinanceFuturesEndpoint;
begin
  inherited;
  // ... a stopped sink is freed once its stop has completed
  FRetired.Sweep(Clock.LocalNow);
  // ... every stream queued since the last tick leaves in one paced frame
  for vEndpoint := Low(TsgcTraderBinanceFuturesEndpoint)
    to High(TsgcTraderBinanceFuturesEndpoint) do
    if FUp[vEndpoint] then
      FPacers[vEndpoint].Flush;
  if (FTimeSyncDue > 0) and (Clock.LocalNow >= FTimeSyncDue) then
    DoScheduleTimeSync;
  for vEndpoint := Low(TsgcTraderBinanceFuturesEndpoint)
    to High(TsgcTraderBinanceFuturesEndpoint) do
    DoTickRotation(vEndpoint, Clock.LocalNow);
  // ... a connection can stop delivering without any disconnect from the
  // ... client: its silence takes it down
  DoTickSilent(bfpPublic, Clock.LocalNow);
  DoTickSilent(bfpMarket, Clock.LocalNow);
end;

function TsgcTraderBroker_BinanceUSDM.SupportedOrderKinds: TsgcTraderOrderKinds;
begin
  Result := [tokMarket, tokLimit, tokLimitMaker, tokStopMarket, tokStopLimit,
    tokTakeProfitMarket, tokTakeProfitLimit];
end;

procedure TsgcTraderBroker_BinanceUSDM.DoApplyAccountFees
  (var aList: TArray<TsgcTraderInstrument>);
var
  vRates: TArray<TsgcTraderDecimal>;
  i: Integer;
begin
  for i := 0 to High(aList) do
    if FFees.TryGetValue(aList[i].NativeSymbol, vRates) and (Length(vRates) = 2)
    then
      sgcTraderSetFees(aList[i], vRates[0], vRates[1], False);
end;

procedure TsgcTraderBroker_BinanceUSDM.DoApplyFillOnce
  (const aFill: TsgcTraderFill);
var
  vSum: TsgcTraderDecimal;
begin
  // ... a trade comes from the push or from the trades of the order: it is
  // ... applied once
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

procedure TsgcTraderBroker_BinanceUSDM.DoCheckFills(const aOrder
  : TsgcTraderOrder);
var
  vSum: TsgcTraderDecimal;
begin
  // ... the filled quantity of the order (reconcile or query by client id)
  // ... is larger than the sum of the fills already applied: the trades made
  // ... while the user data stream was down are read over REST
  if (aOrder.ExchangeOrderId = '') or (aOrder.FilledQty.Sign <= 0) then
    Exit;
  if not FFillQty.TryGetValue(aOrder.ExchangeOrderId, vSum) then
    vSum := TsgcTraderDecimal.Zero;
  if aOrder.FilledQty > vSum then
    DoFetchFills(aOrder);
end;

procedure TsgcTraderBroker_BinanceUSDM.DoFetchFills(const aOrder
  : TsgcTraderOrder);
var
  vInstrument: TsgcTraderInstrument;
  vCid, vSymbol, vNative, vOrderId: string;
begin
  if not Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) then
    Exit;
  vCid := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  vNative := vInstrument.NativeSymbol;
  vOrderId := aOrder.ExchangeOrderId;
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoWeight(CS_SGCTRADER_BINANCE_USDM_W_USER_TRADES)],
    procedure(aClient: TObject)
    var
      vRows, vAll: TArray<TsgcTraderFill>;
      vKey, vParams, vFrom: string;
      vLast: Int64;
      vPages, i: Integer;
      vMore: Boolean;
    begin
      vAll := nil;
      vFrom := '';
      vPages := 0;
      // ... the trades of the order oldest first; a full page goes on after
      // ... its highest trade id (symbol + orderId + fromId)
      repeat
        vParams := 'symbol=' + vNative + '&orderId=' + vOrderId + '&limit=' +
          IntToStr(CS_SGCTRADER_BINANCE_USDM_USER_TRADES_LIMIT);
        vKey := 'GET /fapi/v1/userTrades?';
        if vFrom <> '' then
        begin
          vParams := vParams + '&fromId=' + vFrom;
          vKey := vKey + 'fromId=' + vFrom + '&';
        end;
        vKey := vKey + 'limit=' +
          IntToStr(CS_SGCTRADER_BINANCE_USDM_USER_TRADES_LIMIT) + '&orderId=' +
          vOrderId + '&symbol=' + vNative;
        vRows := sgcTraderBinanceFuturesParseUserTrades(DoFetch(aClient, vKey,
          'GET', '/fapi/v1/userTrades', vParams, True, True), BrokerId,
          Instruments);
        vAll := vAll + vRows;
        Inc(vPages);
        vMore := Length(vRows) >= CS_SGCTRADER_BINANCE_USDM_USER_TRADES_LIMIT;
        if vMore then
        begin
          vLast := 0;
          for i := 0 to High(vRows) do
            if StrToInt64(vRows[i].TradeId) > vLast then
              vLast := StrToInt64(vRows[i].TradeId);
          vFrom := IntToStr(vLast + 1);
        end;
      until not vMore or (vPages >= CS_SGCTRADER_BINANCE_USDM_MAX_FILL_PAGES);
      if vMore then
        raise EsgcTraderBroker.Create('too many fill pages');
      PostCommand(procedure
        var
          vFill: TsgcTraderFill;
          j: Integer;
        begin
          for j := 0 to High(vAll) do
            if vAll[j].ExchangeOrderId = vOrderId then
            begin
              vFill := vAll[j];
              vFill.ClientOrderId := vCid;
              DoApplyFillOnce(vFill);
            end;
        end);
    end, DoRestError('Fills', vSymbol)));
end;

procedure TsgcTraderBroker_BinanceUSDM.DoLoadFees(const aSymbol,
  aNative: string);
var
  vSymbol, vNative: string;
begin
  vSymbol := aSymbol;
  vNative := aNative;
  FFees.AddOrSetValue(vNative, nil);
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoWeight(CS_SGCTRADER_BINANCE_USDM_W_COMMISSION)],
    procedure(aClient: TObject)
    var
      vMaker, vTaker: TsgcTraderDecimal;
    begin
      if not sgcTraderBinanceFuturesParseCommissionRate(DoFetch(aClient,
        'GET /fapi/v1/commissionRate?symbol=' + vNative, 'GET',
        '/fapi/v1/commissionRate', 'symbol=' + vNative, True, True), vNative,
        vMaker, vTaker) then
        raise EsgcTraderBroker.Create('fees: the answer is for another symbol');
      PostCommand(procedure
        var
          vInstrument: TsgcTraderInstrument;
        begin
          FFees.AddOrSetValue(vNative, [vMaker, vTaker]);
          if Instruments.TryGet(BrokerId, vSymbol, vInstrument) then
          begin
            sgcTraderSetFees(vInstrument, vMaker, vTaker, False);
            Instruments.AddOrUpdate(vInstrument);
          end;
        end);
    end, DoRestError('Fees', vSymbol)));
end;

procedure TsgcTraderBroker_BinanceUSDM.DoSubscribe(const aSymbol: string;
aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vInstrument: TsgcTraderInstrument;
  vStream: TsgcTraderStream;
  vEntry: TStreamEntry;
  vNames, vNew: TArray<string>;
  vKinds: TArray<TsgcTraderStream>;
  vCount: array [TsgcTraderBinanceFuturesEndpoint] of Integer;
  vEndpoint: TsgcTraderBinanceFuturesEndpoint;
  vBook, vDup: Boolean;
  i, j: Integer;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) or
    (vInstrument.NativeSymbol = '') then
    raise EsgcTraderBroker.Create('unknown instrument ' + aSymbol);
  // the account rates replace the default fees, once per symbol
  if HasCredentials and not FFees.ContainsKey(vInstrument.NativeSymbol) then
    DoLoadFees(aSymbol, vInstrument.NativeSymbol);
  vNew := nil;
  vKinds := nil;
  for vStream := Low(TsgcTraderStream) to High(TsgcTraderStream) do
  begin
    if not(vStream in aStreams) then
      Continue;
    vNames := sgcTraderBinanceUSDMStreamNames(vInstrument.NativeSymbol, vStream,
      aInterval);
    for i := 0 to High(vNames) do
    begin
      // ... held already: the component replays it after a reconnect
      if FStreams.ContainsKey(vNames[i]) then
        Continue;
      vDup := False;
      for j := 0 to High(vNew) do
        if vNew[j] = vNames[i] then
          vDup := True;
      if vDup then
        Continue;
      vNew := vNew + [vNames[i]];
      vKinds := vKinds + [vStream];
    end;
  end;
  // ... Binance limits the streams of every connection
  for vEndpoint := Low(TsgcTraderBinanceFuturesEndpoint)
    to High(TsgcTraderBinanceFuturesEndpoint) do
    vCount[vEndpoint] := 0;
  for vEntry in FStreams.Values do
    Inc(vCount[vEntry.Endpoint]);
  for i := 0 to High(vNew) do
  begin
    vEndpoint := sgcTraderBinanceFuturesStreamEndpoint(vNew[i]);
    Inc(vCount[vEndpoint]);
    if vCount[vEndpoint] > CS_SGCTRADER_BINANCE_USDM_MAX_STREAMS then
      raise EsgcTraderBroker.CreateFmt
        ('Binance USD-M allows %d streams per connection',
        [CS_SGCTRADER_BINANCE_USDM_MAX_STREAMS]);
  end;
  vBook := False;
  for i := 0 to High(vNew) do
  begin
    vEntry.Symbol := aSymbol;
    vEntry.Stream := vKinds[i];
    vEntry.Endpoint := sgcTraderBinanceFuturesStreamEndpoint(vNew[i]);
    // ... queued: every stream queued until the next tick leaves in one
    // ... paced frame of its endpoint (DoPacedSend). True when it cancelled
    // ... a pending unsubscribe, the component still holds the stream
    vEntry.Sent := FPacers[vEntry.Endpoint].Subscribe(vNew[i]);
    FStreams.Add(vNew[i], vEntry);
    if vEntry.Sent and FUp[bfpPublic] and (vKinds[i] = stBook) then
      vBook := True;
  end;
  // ... no new frame for a book still held: its new store needs a snapshot
  if vBook then
    DoResyncBook(aSymbol);
  // ... the mark price and the funding until the first markPrice event
  if stTicker in aStreams then
    DoRequestFunding(aSymbol);
end;

procedure TsgcTraderBroker_BinanceUSDM.DoUnsubscribe(const aSymbol: string;
aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vInstrument: TsgcTraderInstrument;
  vStream: TsgcTraderStream;
  vEntry: TStreamEntry;
  vNames: TArray<string>;
  i: Integer;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) then
    Exit;
  for vStream := Low(TsgcTraderStream) to High(TsgcTraderStream) do
  begin
    if not(vStream in aStreams) then
      Continue;
    vNames := sgcTraderBinanceUSDMStreamNames(vInstrument.NativeSymbol, vStream,
      aInterval);
    for i := 0 to High(vNames) do
    begin
      if not FStreams.TryGetValue(vNames[i], vEntry) then
        Continue;
      FStreams.Remove(vNames[i]);
      // ... paced like the subscribes; a stream never sent leaves the queue
      FPacers[vEntry.Endpoint].Unsubscribe(vNames[i], vEntry.Sent);
    end;
  end;
end;

function TsgcTraderBroker_BinanceUSDM.DoSequencePolicy(const aSymbol: string)
  : TsgcTraderBookSeqPolicy;
begin
  Result := bspBinanceFutures;
end;

function TsgcTraderBroker_BinanceUSDM.DoMarketOf(const aRoute
  : TsgcTraderBinanceFuturesRoute;
out aMarket: TsgcTraderBinanceMarket): Boolean;
var
  vInstrument: TsgcTraderInstrument;
  i: Integer;
begin
  for i := 0 to FMarkets.Count - 1 do
  begin
    if aRoute.SymbolIs(FMarkets.List[i].NativeSymbol) then
    begin
      aMarket := FMarkets.List[i];
      Exit(True);
    end;
  end;
  // ... first message of a symbol: one registry lookup
  Result := (aRoute.SymbolLen > 0) and Instruments.TryGetByNative(BrokerId,
    tmkLinearPerp, aRoute.Symbol, vInstrument) and aMarket.Init(vInstrument);
  if Result then
    FMarkets.Add(aMarket);
end;

procedure TsgcTraderBroker_BinanceUSDM.DoHandleMarketData
  (aEndpoint: TsgcTraderBinanceFuturesEndpoint; const aRaw: string);
var
  vRot: TsgcTraderBinanceRotation;
  vRoute: TsgcTraderBinanceFuturesRoute;
  vMarket: TsgcTraderBinanceMarket;
  vTrade: TsgcTraderBinanceTrade;
  vKline: TsgcTraderBinanceKline;
  vTicker: TsgcTraderTicker;
  vMark: TsgcTraderBinanceFuturesMarkPrice;
  vBook: TsgcTraderBinanceBookTicker;
  vTime: Int64;
begin
  vRot := FRot[aEndpoint];
  if not sgcTraderBinanceFuturesRoute(aRaw, vRoute) then
    Exit;
  if vRoute.EventTime > 0 then
    NotifyPublicMessage(vRoute.EventTime);
  case vRoute.Event of
    bfeDepthUpdate:
      if DoMarketOf(vRoute, vMarket) and sgcTraderBinanceFuturesParseDepthUpdate
        (aRaw, vMarket, FDepth) and
        (not vRot.Filtering or vRot.AcceptDepth(vMarket.Symbol,
        FDepth.SeqInfo.LastId)) then
        ApplyBookDelta(vMarket.Symbol,
          Slice(PsgcTraderBinanceUSDMLevels(FDepth.Bids)^, FDepth.BidCount),
          Slice(PsgcTraderBinanceUSDMLevels(FDepth.Asks)^, FDepth.AskCount),
          FDepth.SeqInfo);
    bfeAggTrade:
      if DoMarketOf(vRoute, vMarket) and sgcTraderBinanceParseTrade(aRaw,
        vMarket, vTrade) and
        (not vRot.Filtering or vRot.AcceptTrade(vMarket.Symbol, vTrade.TradeId))
      then
        ApplyTrade(sgcTraderBinanceToTrade(vMarket, vTrade));
    bfeKline:
      if DoMarketOf(vRoute, vMarket) and sgcTraderBinanceParseKline(aRaw,
        vMarket, vKline) and
        (not vRot.Filtering or vRot.AcceptTime('k' + vMarket.Symbol +
        IntToStr(Ord(vKline.Interval)), vRoute.EventTime)) then
        ApplyCandle(vMarket.Symbol, vKline.Interval, vKline.Candle);
    bfeTicker24h:
      if DoMarketOf(vRoute, vMarket) and
        (not vRot.Filtering or vRot.AcceptTime('t' + vMarket.Symbol,
        vRoute.EventTime)) then
      begin
        // ... the event has no bid and ask: the last bookTicker ones stay
        if not TryGetTicker(vMarket.Symbol, vTicker) then
          vTicker := Default (TsgcTraderTicker);
        vTime := vTicker.Time;
        if sgcTraderBinanceFuturesParseTicker(aRaw, vMarket, vTicker) then
        begin
          if vTime > vTicker.Time then
            vTicker.Time := vTime;
          ApplyTicker(vTicker);
        end;
      end;
    bfeBookTicker:
      if DoMarketOf(vRoute, vMarket) and sgcTraderBinanceParseBookTicker(aRaw,
        vMarket, vBook) and
        (not vRot.Filtering or vRot.AcceptTime('b' + vMarket.Symbol,
        vRoute.EventTime)) then
      begin
        // ... the best bid and ask only: the 24h fields stay
        if not TryGetTicker(vMarket.Symbol, vTicker) then
        begin
          vTicker := Default (TsgcTraderTicker);
          vTicker.Symbol := vMarket.Symbol;
        end;
        vTicker.Bid := TsgcTraderDecimal.FromTicks(vBook.BidTicks,
          vMarket.PriceTick).ToDouble;
        vTicker.BidQty := TsgcTraderDecimal.FromTicks(vBook.BidLots,
          vMarket.LotStep).ToDouble;
        vTicker.Ask := TsgcTraderDecimal.FromTicks(vBook.AskTicks,
          vMarket.PriceTick).ToDouble;
        vTicker.AskQty := TsgcTraderDecimal.FromTicks(vBook.AskLots,
          vMarket.LotStep).ToDouble;
        if vRoute.EventTime > vTicker.Time then
          vTicker.Time := vRoute.EventTime;
        ApplyTicker(vTicker);
      end;
    bfeMarkPrice:
      if DoMarketOf(vRoute, vMarket) and sgcTraderBinanceFuturesParseMarkPrice
        (aRaw, vMarket, vMark) and
        (not vRot.Filtering or vRot.AcceptTime('m' + vMarket.Symbol,
        vRoute.EventTime)) then
        ApplyFunding(vMark.Funding);
    bfeError:
      ReportMessage(bekError, '', 'Binance USD-M market streams: ' + aRaw);
  end;
  // ... the old stream may have caught up with the new one
  if vRot.Active and (vRot.DeliveredMs > 0) then
    DoTrySwitch(aEndpoint);
end;

procedure TsgcTraderBroker_BinanceUSDM.DoApplyAccountUpdate
  (const aUpdate: TsgcTraderBinanceFuturesAccountUpdate);
var
  vBalances: TArray<TsgcTraderBalance>;
  vPositions: TArray<TsgcTraderPosition>;
  vBalance: TsgcTraderBalance;
  vPosition: TsgcTraderPosition;
  i, j: Integer;
begin
  vBalances := Balances;
  for i := 0 to High(aUpdate.Balances) do
  begin
    vBalance.Asset := aUpdate.Balances[i].Asset;
    vBalance.Free := TsgcTraderDecimal.Zero;
    vBalance.Locked := TsgcTraderDecimal.Zero;
    for j := 0 to High(vBalances) do
    begin
      if vBalances[j].Asset = vBalance.Asset then
      begin
        vBalance := vBalances[j];
        Break;
      end;
    end;
    // ... the event has the wallet balance only: the margin in use (Locked)
    // ... stays until the next reconcile and Free is the rest
    vBalance.Free := aUpdate.Balances[i].WalletBalance - vBalance.Locked;
    if vBalance.Free.Sign < 0 then
    begin
      vBalance.Locked := aUpdate.Balances[i].WalletBalance;
      vBalance.Free := TsgcTraderDecimal.Zero;
    end;
    ApplyBalance(vBalance);
  end;
  vPositions := Positions;
  for i := 0 to High(aUpdate.Positions) do
  begin
    vPosition := aUpdate.Positions[i].Position;
    if aUpdate.Positions[i].PositionSide <> bpsBoth then
    begin
      // ... hedge mode is not supported (the reconcile fails in it)
      if vPosition.Qty.Sign <> 0 then
        ReportMessage(bekError, vPosition.Symbol,
          'Binance USD-M hedge mode position ignored: ' + aUpdate.Positions[i]
          .NativeSymbol);
      Continue;
    end;
    if vPosition.Symbol = '' then
      Continue;
    // ... the event has no leverage: keep the stored one
    if vPosition.Leverage = 0 then
    begin
      for j := 0 to High(vPositions) do
      begin
        if vPositions[j].Symbol = vPosition.Symbol then
        begin
          vPosition.Leverage := vPositions[j].Leverage;
          Break;
        end;
      end;
    end;
    ApplyPosition(vPosition);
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

function TsgcTraderBroker_BinanceUSDM.DoDropPrivate: Boolean;
begin
  // ... only a connected private side outside a rotation
  Result := FUp[bfpPrivate] and not FRot[bfpPrivate].Active;
  if not Result then
    Exit;
  if Offline then
  begin
    // ... no socket: the down item its OnDisconnect pushes
    DoSocketPush(TsgcTraderBinanceRotation.SlotChannel
      (CS_SGCTRADER_BINANCE_CH_PRIVATE_CONN, FRot[bfpPrivate].Slot),
      CS_SGCTRADER_BINANCE_CONN_DOWN, True);
    Exit;
  end;
  Result := (FSinks[bfpPrivate] <> nil) and (FSinks[bfpPrivate].FClient <> nil);
  if Result then
    Result := DoDropConnection(FSinks[bfpPrivate].FClient);
end;

procedure TsgcTraderBroker_BinanceUSDM.DoPrivateDown(const aReason: string);
begin
  if FUp[bfpPrivate] then
  begin
    FUp[bfpPrivate] := False;
    NotifyPrivateDisconnected;
  end;
  ReportMessage(bekInfo, '', 'Binance USD-M user data stream: ' + aReason);
end;

procedure TsgcTraderBroker_BinanceUSDM.DoHandlePrivate(const aRaw: string);
var
  vRoute: TsgcTraderBinanceFuturesRoute;
  vMarket: TsgcTraderBinanceMarket;
  vReport: TsgcTraderBinanceFuturesExecution;
  vAccount: TsgcTraderBinanceFuturesAccountUpdate;
  vCall: TsgcTraderBinanceFuturesMarginCall;
  i: Integer;
begin
  if not sgcTraderBinanceFuturesRoute(aRaw, vRoute) then
  begin
    ReportMessage(bekError, '', 'Binance USD-M user data: malformed message');
    Exit;
  end;
  case vRoute.Event of
    bfeOrderUpdate:
      if DoMarketOf(vRoute, vMarket) and sgcTraderBinanceFuturesParseOrderUpdate
        (aRaw, vMarket, vReport) then
      begin
        ApplyOrderUpdate(vReport.Order);
        // ... a fill comes from here or, for the trades made while the user
        // ... data stream was down, from GET /fapi/v1/userTrades: it is
        // ... applied once by trade id
        if vReport.HasFill then
        begin
          DoApplyFillOnce(vReport.Fill);
          if vReport.Liquidation then
            ReportMessage(bekInfo, vMarket.Symbol,
              'Binance USD-M liquidation fill: ' + vReport.Fill.Qty.ToString +
              ' at ' + vReport.Fill.Price.ToString);
        end;
      end
      else
        ReportMessage(bekError, vRoute.Symbol,
          'Binance USD-M user data: ORDER_TRADE_UPDATE not parsed');
    bfeAccountUpdate:
      if sgcTraderBinanceFuturesParseAccountUpdate(aRaw, BrokerId, Instruments,
        vAccount) then
        DoApplyAccountUpdate(vAccount)
      else
        ReportMessage(bekError, '',
          'Binance USD-M user data: ACCOUNT_UPDATE not parsed');
    bfeMarginCall:
      if sgcTraderBinanceFuturesParseMarginCall(aRaw, BrokerId, Instruments,
        vCall) then
      begin
        for i := 0 to High(vCall.Positions) do
          ReportMessage(bekInfo, vCall.Positions[i].Position.Symbol,
            'Binance USD-M margin call: ' + vCall.Positions[i].NativeSymbol +
            ' position ' + vCall.Positions[i].Position.Qty.ToString +
            ', cross wallet ' + vCall.CrossWalletBalance.ToString);
      end
      else
        ReportMessage(bekError, '',
          'Binance USD-M user data: MARGIN_CALL not parsed');
    bfeListenKeyExpired:
      // ... the component renews the listenKey and connects again
      DoPrivateDown('listen key expired, reconnecting');
    bfeTradeLite:
      // ... repeats the fills of ORDER_TRADE_UPDATE: dropped
      Exit;
    bfeError:
      if not DoCheckAuth(aRaw) then
        ReportMessage(bekError, '', 'Binance USD-M user data: ' + aRaw);
  end;
end;

procedure TsgcTraderBroker_BinanceUSDM.DoHandleConn
  (aEndpoint: TsgcTraderBinanceFuturesEndpoint; const aRaw: string);
var
  vRot: TsgcTraderBinanceRotation;
begin
  vRot := FRot[aEndpoint];
  if aRaw = CS_SGCTRADER_BINANCE_CONN_UP then
  begin
    if vRot.Active and vRot.OldDown then
    begin
      // ... the old connection is back: it replaces the new one
      vRot.OldDown := False;
      DoAbandon(aEndpoint, 'the old connection is back');
    end;
    vRot.ConnectedMs := Clock.LocalNow;
    FLastDataMs[aEndpoint] := Clock.LocalNow;
    case aEndpoint of
      bfpPublic:
        begin
          FUp[bfpPublic] := True;
          // ... a reconnect: the local clock may have moved while it was down
          if FPublicSeen then
            DoScheduleTimeSync;
          FPublicSeen := True;
          NotifyPublicConnected;
          DoSendPending(bfpPublic);
        end;
      bfpMarket:
        begin
          FUp[bfpMarket] := True;
          DoSendPending(bfpMarket);
        end;
      bfpPrivate:
        // ... the listenKey connection is the user data stream: ready once
        // ... it is up, which starts the reconcile
        if not FUp[bfpPrivate] then
        begin
          FUp[bfpPrivate] := True;
          NotifyPrivateConnected;
          NotifyAuthenticated;
          NotifyPrivateReady;
        end;
    end;
  end
  else if aRaw = CS_SGCTRADER_BINANCE_CONN_DOWN then
  begin
    if vRot.Active then
    begin
      // ... a planned close: the books stay, the new connection takes over
      vRot.OldDown := True;
      if aEndpoint = bfpPrivate then
        DoPrivateDown('disconnected, the new connection takes over')
      else
      begin
        FUp[aEndpoint] := False;
        ReportMessage(bekInfo, '', 'Binance USD-M ' + CS_ENDPOINT_NAME
          [aEndpoint] + ': the old connection closed, the new one takes over');
      end;
      DoTrySwitch(aEndpoint);
      Exit;
    end;
    vRot.ConnectedMs := 0;
    case aEndpoint of
      bfpPublic:
        begin
          // ... resets the books, the next up resyncs them
          FUp[bfpPublic] := False;
          // ... the WatchDog reconnect can hang as the one of the market
          // ... streams does: the watch stays armed until data comes, the
          // ... session stays Degraded with the down meanwhile
          if FSilentDrops[bfpPublic] = 0 then
          begin
            FSilentDrops[bfpPublic] := 1;
            FLastDataMs[bfpPublic] := Clock.LocalNow;
          end;
          NotifyPublicDisconnected;
        end;
      bfpMarket:
        begin
          // ... the books are on /public: they stay valid
          FUp[bfpMarket] := False;
          // ... the WatchDog reconnects it and that can hang without any
          // ... outcome: the watch stays armed until data comes, with the
          // ... doubled window that leaves the WatchDog time to reconnect;
          // ... a failed attempt that reports a down again keeps the window
          if FSilentDrops[bfpMarket] = 0 then
          begin
            FSilentDrops[bfpMarket] := 1;
            FLastDataMs[bfpMarket] := Clock.LocalNow;
          end;
          ReportMessage(bekInfo, '',
            'Binance USD-M market streams: disconnected');
        end;
      bfpPrivate:
        DoPrivateDown('disconnected');
    end;
  end
  else if aRaw = CS_SGCTRADER_BINANCE_USDM_CONN_SHUTDOWN then
  begin
    if aEndpoint = bfpPrivate then
      // ... the component reconnects the user data stream at once
      DoPrivateDown('server shutdown, reconnecting')
    else
    begin
      // ... a planned close: make before break
      DoStartRotation(aEndpoint, 'server shutdown');
      if not vRot.Active then
        ReportMessage(bekInfo, '', 'Binance USD-M ' + CS_ENDPOINT_NAME
          [aEndpoint] + ': server shutdown');
    end;
  end
  else if StartsStr(CS_SGCTRADER_BINANCE_CONN_CLOSED, aRaw) then
    sgcTraderLog.Info('Binance USD-M', 'the venue closed the connection, ' +
      Copy(aRaw, Length(CS_SGCTRADER_BINANCE_CONN_CLOSED) + 1, MaxInt))
  else if StartsStr(CS_SGCTRADER_BINANCE_CONN_ERROR, aRaw) then
  begin
    if (aEndpoint = bfpPrivate) and
      DoCheckAuth(Copy(aRaw, Length(CS_SGCTRADER_BINANCE_CONN_ERROR) + 1,
      MaxInt)) then
      Exit;
    ReportMessage(bekError, '', 'Binance USD-M ' + CS_ENDPOINT_NAME[aEndpoint] +
      ': ' + Copy(aRaw, Length(CS_SGCTRADER_BINANCE_CONN_ERROR) + 1, MaxInt));
  end;
end;

function TsgcTraderBroker_BinanceUSDM.DoCheckAuth(const aText: string): Boolean;
var
  vReason: string;
begin
  Result := sgcTraderBinanceAuthError(aText, vReason);
  if not Result then
    Exit;
  // ... a definite answer: the same key cannot succeed, so no retry
  if FSinks[bfpPrivate] <> nil then
  begin
    FSinks[bfpPrivate].FClient.WatchDog.Enabled := False;
    FSinks[bfpPrivate].DoStop;
  end;
  FUp[bfpPrivate] := False;
  ReportMessage(bekError, '', 'Binance USD-M user data stream: ' + vReason);
  NotifyAuthFailed(vReason);
end;

procedure TsgcTraderBroker_BinanceUSDM.DoStartRotation
  (aEndpoint: TsgcTraderBinanceFuturesEndpoint; const aReason: string);
var
  vRot: TsgcTraderBinanceRotation;
begin
  vRot := FRot[aEndpoint];
  // ... nothing to keep while it is down: the reconnect handles it
  if vRot.Active or not FUp[aEndpoint] then
    Exit;
  vRot.Start(Clock.LocalNow, aReason);
  ReportMessage(bekInfo, '', 'Binance USD-M ' + CS_ENDPOINT_NAME[aEndpoint] +
    ': rotating the connection (' + aReason + ')');
  // ... the old connection must not reconnect by itself meanwhile
  if FSinks[aEndpoint] <> nil then
    FSinks[aEndpoint].FClient.WatchDog.Enabled := False;
  if Offline then
    Exit;
  FNext[aEndpoint] := DoCreateSink(aEndpoint, 1 - vRot.Slot);
  FNext[aEndpoint].DoStart;
end;

procedure TsgcTraderBroker_BinanceUSDM.DoSubscribeNext
  (aEndpoint: TsgcTraderBinanceFuturesEndpoint);
var
  vKeys: TArray<string>;
  vNames: TList<string>;
  vEntry: TStreamEntry;
  vRot: TsgcTraderBinanceRotation;
  i: Integer;
begin
  vRot := FRot[aEndpoint];
  vKeys := FStreams.Keys.ToArray;
  TArray.Sort<string>(vKeys);
  vNames := TList<string>.Create;
  try
    for i := 0 to High(vKeys) do
    begin
      vEntry := FStreams[vKeys[i]];
      if (vEntry.Endpoint = aEndpoint) and vEntry.Sent then
        vNames.Add(vKeys[i]);
    end;
    vRot.Names := vNames.ToArray;
  finally
    vNames.Free;
  end;
  // ... nothing to wait for
  if Length(vRot.Names) = 0 then
  begin
    DoSwitch(aEndpoint);
    Exit;
  end;
  if FNext[aEndpoint] = nil then
    Exit;
  try
    i := 0;
    while i < Length(vRot.Names) do
    begin
      FNext[aEndpoint].FWS.SubscribeStreams
        (Copy(vRot.Names, i, CS_SGCTRADER_BINANCE_REPLAY_BATCH));
      Inc(i, CS_SGCTRADER_BINANCE_REPLAY_BATCH);
    end;
  except
    on E: Exception do
      ReportMessage(bekError, '', 'Binance USD-M ' + CS_ENDPOINT_NAME[aEndpoint]
        + ', new connection: ' + E.Message);
  end;
end;

procedure TsgcTraderBroker_BinanceUSDM.DoHandleNext
  (aEndpoint: TsgcTraderBinanceFuturesEndpoint; aConn: Boolean;
const aRaw: string);
var
  vRot: TsgcTraderBinanceRotation;
  vRoute: TsgcTraderBinanceFuturesRoute;
  vMarket: TsgcTraderBinanceMarket;
begin
  vRot := FRot[aEndpoint];
  if aConn then
  begin
    if aRaw = CS_SGCTRADER_BINANCE_CONN_UP then
    begin
      vRot.NextUpMs := Clock.LocalNow;
      // ... the user data stream needs no subscription: the new connection
      // ... takes over once it is up
      if aEndpoint = bfpPrivate then
        DoSwitch(aEndpoint)
      else
        DoSubscribeNext(aEndpoint);
    end
    else if aRaw = CS_SGCTRADER_BINANCE_CONN_DOWN then
      DoAbandon(aEndpoint, 'the new connection closed')
    else if StartsStr(CS_SGCTRADER_BINANCE_CONN_CLOSED, aRaw) then
      sgcTraderLog.Info('Binance USD-M', 'the venue closed the connection, ' +
        Copy(aRaw, Length(CS_SGCTRADER_BINANCE_CONN_CLOSED) + 1, MaxInt))
    else if StartsStr(CS_SGCTRADER_BINANCE_CONN_ERROR, aRaw) then
      ReportMessage(bekError, '', 'Binance USD-M ' + CS_ENDPOINT_NAME[aEndpoint]
        + ', new connection: ' + Copy(aRaw,
        Length(CS_SGCTRADER_BINANCE_CONN_ERROR) + 1, MaxInt));
  end
  else if aEndpoint = bfpPrivate then
  begin
    // ... its up comes first: only a late up item gets here
    if vRot.NextUpMs = 0 then
      vRot.NextUpMs := Clock.LocalNow;
    DoSwitch(aEndpoint);
    DoHandlePrivate(aRaw);
  end
  else if sgcTraderBinanceFuturesRoute(aRaw, vRoute) and (vRoute.EventTime > 0)
  then
  begin
    vRot.Hold(aRaw);
    if (vRoute.Event = bfeDepthUpdate) and DoMarketOf(vRoute, vMarket) and
      sgcTraderBinanceFuturesParseDepthUpdate(aRaw, vMarket, FDepth) then
      vRot.NoteFirstDepth(vMarket.Symbol, FDepth.SeqInfo.PrevLastId);
    if vRot.DeliveredMs = 0 then
      vRot.DeliveredMs := Clock.LocalNow;
    DoTrySwitch(aEndpoint);
  end;
end;

procedure TsgcTraderBroker_BinanceUSDM.DoTrySwitch
  (aEndpoint: TsgcTraderBinanceFuturesEndpoint);
var
  vRot: TsgcTraderBinanceRotation;
begin
  vRot := FRot[aEndpoint];
  if not vRot.Active or (vRot.NextUpMs = 0) or (vRot.DeliveredMs = 0) then
    Exit;
  // ... the old stream keeps the books until it caught up with the new one;
  // ... a book the new one does not chain (pu) resyncs by its own rule
  if not vRot.OldDown and not vRot.CaughtUp and
    (Clock.LocalNow - vRot.DeliveredMs < CS_SGCTRADER_BINANCE_ROTATE_CATCHUP_MS)
  then
    Exit;
  DoSwitch(aEndpoint);
end;

procedure TsgcTraderBroker_BinanceUSDM.DoSwitch
  (aEndpoint: TsgcTraderBinanceFuturesEndpoint);
var
  vRot: TsgcTraderBinanceRotation;
  vOld: TSink;
  vHeld, vKeys: TArray<string>;
  vEntry: TStreamEntry;
  vWasUp: Boolean;
  i: Integer;
begin
  vRot := FRot[aEndpoint];
  vOld := FSinks[aEndpoint];
  FSinks[aEndpoint] := FNext[aEndpoint];
  FNext[aEndpoint] := nil;
  // ... every later item of the old slot is stale
  if vOld <> nil then
  begin
    // ... the new connection uses the same listenKey: keep it alive
    if aEndpoint = bfpPrivate then
      vOld.FWS.Binance.ListenKeyOnDisconnect := blkodDoNothing;
    DoRetireSink(vOld);
  end
  else
    TInterlocked.Increment(FGens[aEndpoint, vRot.Slot]);
  vHeld := vRot.TakeHeld;
  vWasUp := FUp[aEndpoint];
  FUp[aEndpoint] := True;
  vRot.Finish(Clock.LocalNow, True);
  ReportMessage(bekInfo, '', 'Binance USD-M ' + CS_ENDPOINT_NAME[aEndpoint] +
    ': switched to the new connection');
  if aEndpoint = bfpPrivate then
  begin
    if not vWasUp then
    begin
      NotifyPrivateConnected;
      NotifyAuthenticated;
    end;
    // ... the reconcile confirms that the switch lost nothing
    NotifyPrivateReady;
    Exit;
  end;
  // ... streams subscribed on the old connection after the new one got its
  // ... list
  vKeys := FStreams.Keys.ToArray;
  for i := 0 to High(vKeys) do
  begin
    vEntry := FStreams[vKeys[i]];
    if (vEntry.Endpoint = aEndpoint) and vEntry.Sent and not vRot.Sent(vKeys[i])
    then
    begin
      vEntry.Sent := False;
      FStreams[vKeys[i]] := vEntry;
      FPacers[aEndpoint].Subscribe(vKeys[i]);
    end;
  end;
  for i := 0 to High(vHeld) do
    DoHandleMarketData(aEndpoint, vHeld[i]);
end;

procedure TsgcTraderBroker_BinanceUSDM.DoAbandon
  (aEndpoint: TsgcTraderBinanceFuturesEndpoint; const aReason: string);
var
  vRot: TsgcTraderBinanceRotation;
  vNow: Int64;
begin
  vRot := FRot[aEndpoint];
  if not vRot.Active then
    Exit;
  if FNext[aEndpoint] <> nil then
  begin
    DoRetireSink(FNext[aEndpoint]);
    FNext[aEndpoint] := nil;
  end;
  vNow := Clock.LocalNow;
  vRot.Finish(vNow, False);
  ReportMessage(bekInfo, '', 'Binance USD-M ' + CS_ENDPOINT_NAME[aEndpoint] +
    ': rotation abandoned, ' + aReason);
  // ... the WatchDog of the old connection reconnects it when it is down
  if FSinks[aEndpoint] <> nil then
    FSinks[aEndpoint].FClient.WatchDog.Enabled := True;
  if vRot.OldDown then
  begin
    // ... an unplanned drop after all
    vRot.ConnectedMs := 0;
    if aEndpoint = bfpPublic then
      NotifyPublicDisconnected;
  end
  else
    vRot.ConnectedMs := vNow - CS_SGCTRADER_BINANCE_ROTATE_AFTER_MS +
      CS_SGCTRADER_BINANCE_ROTATE_RETRY_MS;
end;

procedure TsgcTraderBroker_BinanceUSDM.DoTickRotation
  (aEndpoint: TsgcTraderBinanceFuturesEndpoint; aNowMs: Int64);
var
  vRot: TsgcTraderBinanceRotation;
begin
  vRot := FRot[aEndpoint];
  vRot.Expire(aNowMs);
  if vRot.Active then
  begin
    DoTrySwitch(aEndpoint);
    if vRot.Active and
      (aNowMs - vRot.StartMs >= CS_SGCTRADER_BINANCE_ROTATE_TIMEOUT_MS) then
      DoAbandon(aEndpoint, 'the new connection did not deliver in time');
  end
  else if FUp[aEndpoint] and (vRot.ConnectedMs > 0) and
    (aNowMs - vRot.ConnectedMs >= CS_SGCTRADER_BINANCE_ROTATE_AFTER_MS) then
    DoStartRotation(aEndpoint, '24 h limit');
end;

function TsgcTraderBroker_BinanceUSDM.DoSilentAfterMs
  (aEndpoint: TsgcTraderBinanceFuturesEndpoint): Int64;
var
  vPair: TPair<string, TStreamEntry>;
begin
  // ... 0: the user data stream without account activity and the trades
  // ... and candles of a quiet symbol stay silent while alive (the client
  // ... answers the pings of the venue by itself)
  Result := 0;
  for vPair in FStreams do
    if vPair.Value.Endpoint = aEndpoint then
      case aEndpoint of
        bfpPublic:
          // ... depth@100ms and bookTicker update many times a second
          Exit(StaleAfterMs);
        bfpMarket:
          // ... the mark price pushes every second whatever the trading
          if vPair.Key.EndsWith('@markPrice@1s') then
            Exit(StaleAfterMs);
      end;
end;

procedure TsgcTraderBroker_BinanceUSDM.DoSilentRecovered
  (aEndpoint: TsgcTraderBinanceFuturesEndpoint);
begin
  FSilentDrops[aEndpoint] := 0;
  if (aEndpoint <> bfpMarket) or not FMarketDegraded then
    Exit;
  FMarketDegraded := False;
  ReportMessage(bekInfo, '', 'Binance USD-M market streams: delivering again');
  NotifyPublicRestored;
end;

procedure TsgcTraderBroker_BinanceUSDM.DoTickSilent
  (aEndpoint: TsgcTraderBinanceFuturesEndpoint; aNowMs: Int64);
const
  // ... the window doubles up to 8 times its base
  CS_SILENT_MAX_SHIFT = 3;
  CS_SILENT_MARKET = 'Binance USD-M market streams silent, no trades, ' +
    'candles or mark price';
var
  vAfter, vSilent: Int64;
  vShift: Integer;
  vKeys: TArray<string>;
  vEntry: TStreamEntry;
  i: Integer;
begin
  vAfter := DoSilentAfterMs(aEndpoint);
  if vAfter = 0 then
    // ... nothing must stream: nothing is dead either
    DoSilentRecovered(aEndpoint);
  // ... after a silence reconnect the endpoint stays watched until data
  // ... comes, also while the new connection never reports up
  if (vAfter = 0) or FRot[aEndpoint].Active or
    not(FUp[aEndpoint] or (FSilentDrops[aEndpoint] > 0)) then
  begin
    // ... not watched: the wait starts when it is
    FLastDataMs[aEndpoint] := aNowMs;
    Exit;
  end;
  // ... every silence reconnect without data since doubles the window
  vShift := FSilentDrops[aEndpoint];
  if vShift > CS_SILENT_MAX_SHIFT then
    vShift := CS_SILENT_MAX_SHIFT;
  vAfter := vAfter shl vShift;
  vSilent := aNowMs - FLastDataMs[aEndpoint];
  if vSilent <= vAfter then
    Exit;
  ReportMessage(bekInfo, '', 'Binance USD-M ' + CS_ENDPOINT_NAME[aEndpoint] +
    ': no data for ' + IntToStr(vSilent) + ' ms, reconnecting');
  Inc(FSilentDrops[aEndpoint]);
  // ... the window of the new connection starts now, up or not
  FLastDataMs[aEndpoint] := aNowMs;
  if (aEndpoint = bfpMarket) and not FMarketDegraded then
  begin
    // ... the books are on /public and stay; the session is Degraded until
    // ... the market streams deliver again
    FMarketDegraded := True;
    sgcTraderLog.Warn('Binance USD-M', CS_SILENT_MARKET);
    NotifyPublicDegraded(CS_SILENT_MARKET);
  end;
  FUp[aEndpoint] := False;
  FRot[aEndpoint].ConnectedMs := 0;
  FPacers[aEndpoint].Clear;
  // ... the session follows /public only: it leaves Live and the books
  // ... reset, the next up resyncs them
  if aEndpoint = bfpPublic then
    NotifyPublicStale;
  // ... a new component holds nothing: the streams of the endpoint are
  // ... sent again from its up
  vKeys := FStreams.Keys.ToArray;
  for i := 0 to High(vKeys) do
  begin
    vEntry := FStreams[vKeys[i]];
    if vEntry.Endpoint = aEndpoint then
    begin
      vEntry.Sent := False;
      FStreams[vKeys[i]] := vEntry;
    end;
  end;
  // ... closed and opened through the adapter, not the WatchDog of the
  // ... client
  DoRetire(aEndpoint);
  if not Offline then
    DoConnect(aEndpoint)
  else if FOfflineSinks then
    FSinks[aEndpoint] := DoCreateSink(aEndpoint, FRot[aEndpoint].Slot);
end;

procedure TsgcTraderBroker_BinanceUSDM.DoHandleMessage(const aChannel,
  aRaw: string; aRecvMs: Int64);
var
  vBase: string;
  vSlot: Integer;
  vEndpoint: TsgcTraderBinanceFuturesEndpoint;
  vConn: Boolean;
begin
  vSlot := TsgcTraderBinanceRotation.SplitChannel(aChannel, vBase);
  vConn := True;
  if vBase = CS_SGCTRADER_BINANCE_CH_PUBLIC then
  begin
    vEndpoint := bfpPublic;
    vConn := False;
  end
  else if vBase = CS_SGCTRADER_BINANCE_USDM_CH_MARKET then
  begin
    vEndpoint := bfpMarket;
    vConn := False;
  end
  else if vBase = CS_SGCTRADER_BINANCE_CH_PRIVATE then
  begin
    vEndpoint := bfpPrivate;
    vConn := False;
  end
  else if vBase = CS_SGCTRADER_BINANCE_CH_PUBLIC_CONN then
    vEndpoint := bfpPublic
  else if vBase = CS_SGCTRADER_BINANCE_USDM_CH_MARKET_CONN then
    vEndpoint := bfpMarket
  else if vBase = CS_SGCTRADER_BINANCE_CH_PRIVATE_CONN then
    vEndpoint := bfpPrivate
  else
    Exit;
  if vSlot <> FRot[vEndpoint].Slot then
  begin
    // ... the new connection of a rotation, otherwise a retired one
    if FRot[vEndpoint].Active then
      DoHandleNext(vEndpoint, vConn, aRaw);
    Exit;
  end;
  if not vConn then
  begin
    FLastDataMs[vEndpoint] := Clock.LocalNow;
    if FSilentDrops[vEndpoint] > 0 then
      DoSilentRecovered(vEndpoint);
  end;
  if vConn then
    DoHandleConn(vEndpoint, aRaw)
  else if vEndpoint = bfpPrivate then
    DoHandlePrivate(aRaw)
  else
    DoHandleMarketData(vEndpoint, aRaw);
end;

function TsgcTraderBroker_BinanceUSDM.DoCreateRestClient: TObject;
var
  vClient: TsgcTraderBinanceUSDMRestClient;
begin
  vClient := TsgcTraderBinanceUSDMRestClient.Create(nil);
  try
    // SChannel as the WebSocket clients: the app ships no OpenSSL libraries
    vClient.TLSOptions.IOHandler := iohSChannel;
    sgcTraderSetRestTimeouts(vClient);
    FCredLock.Enter;
    try
      vClient.BinanceOptions.ApiKey := FApiKey;
      vClient.BinanceOptions.ApiSecret := FApiSecret;
    finally
      FCredLock.Leave;
    end;
    vClient.BinanceOptions.TestNet := FTestNet;
    vClient.BinanceOptions.RecvWindow := CS_SGCTRADER_BINANCE_RECV_WINDOW;
    vClient.FuturesContracts := bfchUSDT;
  except
    vClient.Free;
    raise;
  end;
  Result := vClient;
end;

procedure TsgcTraderBroker_BinanceUSDM.DoLoadInstruments;
begin
  // ... Start: the server time first, with or without keys
  FPublicSeen := False;
  DoScheduleTimeSync;
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoWeight(CS_SGCTRADER_BINANCE_USDM_W_EXCHANGE_INFO)],
    procedure(aClient: TObject)
    var
      vInfo: TArray<TsgcTraderBinanceSymbolInfo>;
      vList: TArray<TsgcTraderInstrument>;
      i: Integer;
    begin
      vInfo := sgcTraderBinanceFuturesParseExchangeInfo(DoFetch(aClient,
        'GET /fapi/v1/exchangeInfo', 'GET', '/fapi/v1/exchangeInfo', '', False,
        False), BrokerId);
      SetLength(vList, Length(vInfo));
      for i := 0 to High(vInfo) do
        vList[i] := vInfo[i].instrument;
      PostCommand(procedure
        begin
          DoApplyAccountFees(vList);
          ApplyInstruments(vList);
        end);
    end, DoRestError('Load instruments', '')));
end;

procedure TsgcTraderBroker_BinanceUSDM.DoResyncBook(const aSymbol: string);
var
  vSymbol, vKey, vParams: string;
  vInstrument: TsgcTraderInstrument;
  vMarket: TsgcTraderBinanceMarket;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) or
    not vMarket.Init(vInstrument) then
  begin
    ReportMessage(bekError, aSymbol, 'Book snapshot: unknown instrument');
    Exit;
  end;
  vSymbol := aSymbol;
  vParams := 'symbol=' + vInstrument.NativeSymbol + '&limit=' +
    IntToStr(CS_SGCTRADER_BINANCE_USDM_DEPTH_LIMIT);
  vKey := 'GET /fapi/v1/depth?limit=' +
    IntToStr(CS_SGCTRADER_BINANCE_USDM_DEPTH_LIMIT) + '&symbol=' +
    vInstrument.NativeSymbol;
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoWeight(CS_SGCTRADER_BINANCE_USDM_W_DEPTH_1000)],
    procedure(aClient: TObject)
    var
      vSeq: Int64;
      vBids, vAsks: TArray<TsgcTraderBookLevel>;
    begin
      sgcTraderBinanceParseDepth(DoFetch(aClient, vKey, 'GET', '/fapi/v1/depth',
        vParams, False, False), vMarket, vSeq, vBids, vAsks);
      PostCommand(procedure
        begin
          ApplyBookSnapshot(vSymbol, vBids, vAsks, vSeq);
        end);
    end, DoRestError('Book snapshot', aSymbol)));
end;

procedure TsgcTraderBroker_BinanceUSDM.DoRequestFunding(const aSymbol: string);
var
  vSymbol, vKey, vParams: string;
  vInstrument: TsgcTraderInstrument;
  vMarket: TsgcTraderBinanceMarket;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) or
    not vMarket.Init(vInstrument) then
  begin
    ReportMessage(bekError, aSymbol, 'Funding: unknown instrument');
    Exit;
  end;
  vSymbol := aSymbol;
  vParams := 'symbol=' + vInstrument.NativeSymbol;
  vKey := 'GET /fapi/v1/premiumIndex?symbol=' + vInstrument.NativeSymbol;
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoWeight(CS_SGCTRADER_BINANCE_USDM_W_PREMIUM_INDEX)],
    procedure(aClient: TObject)
    var
      vMark: TsgcTraderBinanceFuturesMarkPrice;
      vFunding: TsgcTraderFunding;
    begin
      vMark := sgcTraderBinanceFuturesParsePremiumIndex(DoFetch(aClient, vKey,
        'GET', '/fapi/v1/premiumIndex', vParams, False, False), vMarket);
      vFunding := vMark.Funding;
      vFunding.Symbol := vSymbol;
      PostCommand(procedure
        begin
          ApplyFunding(vFunding);
        end);
    end, DoRestError('Funding', aSymbol)));
end;

procedure TsgcTraderBroker_BinanceUSDM.DoRequestCandles(const aSymbol: string;
aInterval: TsgcTraderInterval; aEndTime: Int64; aCount: Integer);
var
  vInstrument: TsgcTraderInstrument;
begin
  if aCount <= 0 then
    Exit;
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) then
  begin
    ReportMessage(bekError, aSymbol, 'Candles: unknown instrument');
    Exit;
  end;
  DoCandlePage(aSymbol, vInstrument.NativeSymbol, aInterval, aEndTime, aCount);
end;

procedure TsgcTraderBroker_BinanceUSDM.DoCandlePage(const aSymbol,
  aNative: string; aInterval: TsgcTraderInterval; aEndTime: Int64;
aRemaining: Integer);
var
  vSymbol, vNative, vKey, vParams, vEnd: string;
  vLimit: Integer;
begin
  vSymbol := aSymbol;
  vNative := aNative;
  vLimit := aRemaining;
  if vLimit > CS_SGCTRADER_BINANCE_USDM_KLINES_LIMIT then
    vLimit := CS_SGCTRADER_BINANCE_USDM_KLINES_LIMIT;
  vEnd := '';
  if aEndTime > 0 then
    vEnd := 'endTime=' + IntToStr(aEndTime) + '&';
  vKey := 'GET /fapi/v1/klines?' + vEnd + 'interval=' +
    sgcTraderBinanceIntervalName(aInterval) + '&limit=' + IntToStr(vLimit) +
    '&symbol=' + vNative;
  vParams := 'symbol=' + vNative + '&interval=' + sgcTraderBinanceIntervalName
    (aInterval) + '&limit=' + IntToStr(vLimit);
  if aEndTime > 0 then
    vParams := vParams + '&endTime=' + IntToStr(aEndTime);
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoWeight(sgcTraderBinanceUSDMKlinesWeight(vLimit))],
    procedure(aClient: TObject)
    var
      vCandles: TArray<TsgcTraderCandle>;
    begin
      vCandles := sgcTraderBinanceParseKlines(DoFetch(aClient, vKey, 'GET',
        '/fapi/v1/klines', vParams, False, False), Clock.ServerNow);
      if Length(vCandles) > 0 then
        PostCommand(procedure
          begin
            ApplyCandleHistory(vSymbol, aInterval, vCandles);
          end);
      // ... a full page and more wanted: the page before the oldest candle
      if (Length(vCandles) = vLimit) and (aRemaining > vLimit) then
        DoCandlePage(vSymbol, vNative, aInterval, vCandles[0].OpenTime - 1,
          aRemaining - vLimit);
    end, DoRestError('Candles', aSymbol)));
end;

procedure TsgcTraderBroker_BinanceUSDM.DoReconcile(aGeneration: Integer);
begin
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoWeight(CS_SGCTRADER_BINANCE_USDM_W_OPEN_ORDERS_ALL +
    CS_SGCTRADER_BINANCE_USDM_W_POSITION_RISK +
    CS_SGCTRADER_BINANCE_USDM_W_SYMBOL_CONFIG +
    CS_SGCTRADER_BINANCE_USDM_W_ACCOUNT)], procedure(aClient: TObject)
    var
      vOpen: TArray<TsgcTraderBinanceFuturesOrder>;
      vRisk: TArray<TsgcTraderBinanceFuturesPosition>;
      vAssets: TArray<TsgcTraderBinanceFuturesAsset>;
      vOrders: TArray<TsgcTraderOrder>;
      vPositions: TArray<TsgcTraderPosition>;
      vBalances: TArray<TsgcTraderBalance>;
      vUnknown: TsgcTraderBinanceUnknownSet;
      vHedge: string;
      i, n: Integer;
    begin
      vUnknown := [];
      vOpen := sgcTraderBinanceFuturesParseOpenOrders(DoFetch(aClient,
        'GET /fapi/v1/openOrders', 'GET', '/fapi/v1/openOrders', '', True,
        True), BrokerId, Instruments, vUnknown);
      vRisk := sgcTraderBinanceFuturesParsePositionRisk(DoFetch(aClient,
        'GET /fapi/v3/positionRisk', 'GET', '/fapi/v3/positionRisk', '', True,
        True), BrokerId, Instruments);
      // ... v3 has no leverage and no margin type: symbolConfig has both
      sgcTraderBinanceFuturesApplySymbolConfig(vRisk,
        sgcTraderBinanceFuturesParseSymbolConfig(DoFetch(aClient,
        'GET /fapi/v1/symbolConfig', 'GET', '/fapi/v1/symbolConfig', '',
        True, True)));
      vAssets := sgcTraderBinanceFuturesParseAccount(DoFetch(aClient,
        'GET /fapi/v3/account', 'GET', '/fapi/v3/account', '', True, True));
      SetLength(vOrders, Length(vOpen));
      for i := 0 to High(vOpen) do
        vOrders[i] := vOpen[i].Order;
      vHedge := '';
      SetLength(vPositions, Length(vRisk));
      n := 0;
      for i := 0 to High(vRisk) do
        if vRisk[i].PositionSide <> bpsBoth then
          vHedge := vRisk[i].NativeSymbol
        else if (vRisk[i].Position.Symbol <> '') and (vRisk[i].Position.Qty.Sign
          <> 0) then
        begin
          vPositions[n] := vRisk[i].Position;
          Inc(n);
        end;
      SetLength(vPositions, n);
      if vHedge <> '' then
        raise EsgcTraderBroker.Create('the account is in hedge mode (' + vHedge
          + ' has a LONG or SHORT position side), only the one way mode is ' +
          'supported');
      SetLength(vBalances, Length(vAssets));
      for i := 0 to High(vAssets) do
        vBalances[i] := sgcTraderBinanceFuturesToBalance(vAssets[i]);
      PostCommand(procedure
        var
          k: Integer;
        begin
          CompleteReconcile(aGeneration, True, vOrders, vPositions, vBalances);
          // ... fills made while the user data stream was down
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

procedure TsgcTraderBroker_BinanceUSDM.DoSendOrder(const aOrder
  : TsgcTraderOrder);
var
  vInstrument: TsgcTraderInstrument;
  vId, vSymbol, vKey, vParams: string;
begin
  if not Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aOrder.Symbol);
  // ... raises for an order the venue cannot place: the base rejects it
  vParams := sgcTraderBinanceUSDMOrderParams(aOrder, vInstrument);
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  vKey := 'POST /fapi/v1/order?newClientOrderId=' + vId + '&symbol=' +
    vInstrument.NativeSymbol;
  EnqueueRest(TsgcTraderRestJob.Create
    ([TsgcTraderRateCost.Create(CS_SGCTRADER_BINANCE_BUCKET_ORDERS_10S, 1),
    TsgcTraderRateCost.Create(CS_SGCTRADER_BINANCE_BUCKET_ORDERS_1M, 1)],
    procedure(aClient: TObject)
    var
      vOrder: TsgcTraderBinanceFuturesOrder;
      vUnknown: TsgcTraderBinanceUnknownSet;
      vTime: Int64;
    begin
      vUnknown := [];
      vOrder := sgcTraderBinanceFuturesParseOrder(DoFetch(aClient, vKey, 'POST',
        '/fapi/v1/order', vParams, True, False), BrokerId, Instruments,
        vUnknown);
      vTime := vOrder.Order.UpdateTime;
      if vTime = 0 then
        vTime := vOrder.Order.CreateTime;
      PostCommand(procedure
        begin
          ApplyOrderAck(vId, vOrder.Order.ExchangeOrderId, vTime);
          if vOrder.Order.Status <> tosNew then
            ApplyOrderUpdate(vOrder.Order);
        end);
    end, procedure(E: Exception)
    begin
      DoOrderError(vId, vSymbol, E);
    end));
end;

procedure TsgcTraderBroker_BinanceUSDM.DoSendAmend(const aOrder
  : TsgcTraderOrder; const aNewPrice, aNewQty: TsgcTraderDecimal);
var
  vInstrument: TsgcTraderInstrument;
  vId, vSymbol, vKey, vParams: string;
begin
  if not Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aOrder.Symbol);
  vParams := sgcTraderBinanceUSDMAmendParams(aOrder, vInstrument,
    aNewPrice, aNewQty);
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  vKey := 'PUT /fapi/v1/order?origClientOrderId=' + vId + '&symbol=' +
    vInstrument.NativeSymbol;
  EnqueueRest(TsgcTraderRestJob.Create
    ([TsgcTraderRateCost.Create(CS_SGCTRADER_BINANCE_BUCKET_ORDERS_10S, 1),
    TsgcTraderRateCost.Create(CS_SGCTRADER_BINANCE_BUCKET_ORDERS_1M, 1)],
    procedure(aClient: TObject)
    var
      vOrder: TsgcTraderBinanceFuturesOrder;
      vUnknown: TsgcTraderBinanceUnknownSet;
    begin
      vUnknown := [];
      vOrder := sgcTraderBinanceFuturesParseOrder(DoFetch(aClient, vKey, 'PUT',
        '/fapi/v1/order', vParams, True, False), BrokerId, Instruments,
        vUnknown);
      PostCommand(procedure
        begin
          ApplyOrderUpdate(vOrder.Order);
        end);
    end, procedure(E: Exception)
    var
      vError: TsgcTraderBinanceError;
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
      if DoVenueError(E, vError) and (vError.reason = berTimestamp) then
        DoRequestTimeSync;
      ReportMessage(bekError, vSymbol, 'Amend ' + vId + ': ' + vReason);
    end));
end;

procedure TsgcTraderBroker_BinanceUSDM.DoSendCancel(const aOrder
  : TsgcTraderOrder);
var
  vInstrument: TsgcTraderInstrument;
  vId, vSymbol, vKey, vParams: string;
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
  vParams := 'symbol=' + vInstrument.NativeSymbol + '&origClientOrderId=' + vId;
  vKey := 'DELETE /fapi/v1/order?origClientOrderId=' + vId + '&symbol=' +
    vInstrument.NativeSymbol;
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoWeight(CS_SGCTRADER_BINANCE_USDM_W_CANCEL)], procedure(aClient: TObject)
    var
      vOrder: TsgcTraderBinanceFuturesOrder;
      vUnknown: TsgcTraderBinanceUnknownSet;
    begin
      vUnknown := [];
      vOrder := sgcTraderBinanceFuturesParseOrder(DoFetch(aClient, vKey,
        'DELETE', '/fapi/v1/order', vParams, True, False), BrokerId,
        Instruments, vUnknown);
      PostCommand(procedure
        begin
          ApplyOrderUpdate(vOrder.Order);
        end);
    end, procedure(E: Exception)
    var
      vError: TsgcTraderBinanceError;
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
      // -2011 or -2013: the order is already final at Binance, not an error
      if DoVenueError(E, vError) and (vError.reason = berUnknownOrder) then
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

function TsgcTraderBroker_BinanceUSDM.DoSendCancelAll(const aSymbol: string;
const aOrders: TArray<TsgcTraderOrder>): Boolean;
var
  vGroups: TObjectDictionary<string, TList<string>>;
  vIds: TList<string>;
  vSymbol: string;
  i: Integer;
begin
  // one DELETE /fapi/v1/allOpenOrders per symbol; the base moves aOrders to
  // pending_cancel
  vGroups := TObjectDictionary < string, TList < string >>
    .Create([doOwnsValues]);
  try
    for i := 0 to High(aOrders) do
    begin
      if not vGroups.TryGetValue(aOrders[i].Symbol, vIds) then
      begin
        vIds := TList<string>.Create;
        vGroups.Add(aOrders[i].Symbol, vIds);
      end;
      vIds.Add(aOrders[i].ClientOrderId);
    end;
    for vSymbol in vGroups.Keys do
      DoCancelAllVenueSend(vSymbol, vGroups[vSymbol].ToArray);
  finally
    vGroups.Free;
  end;
  Result := True;
end;

procedure TsgcTraderBroker_BinanceUSDM.DoCancelAllVenueSend(const aGroupSymbol
  : string; const aIds: TArray<string>);
var
  vInstrument: TsgcTraderInstrument;
  vKey, vParams, vSym: string;
  vList: TArray<string>;
begin
  vSym := aGroupSymbol;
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
  vParams := 'symbol=' + vInstrument.NativeSymbol;
  vKey := 'DELETE /fapi/v1/allOpenOrders?symbol=' + vInstrument.NativeSymbol;
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoWeight(CS_SGCTRADER_BINANCE_USDM_W_CANCEL_ALL)],
    procedure(aClient: TObject)
    var
      vError: TsgcTraderBinanceError;
    begin
      if not sgcTraderBinanceFuturesParseAck(DoFetch(aClient, vKey, 'DELETE',
        '/fapi/v1/allOpenOrders', vParams, True, False), vError) then
        raise EsgcTraderBroker.Create('Cancel all refused: ' +
          IntToStr(vError.Code) + ' ' + vError.Msg);
      // ... the answer has no orders: the order stream reports them, or the
      // ... order timeout queries them; their final status is never guessed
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

procedure TsgcTraderBroker_BinanceUSDM.DoQueryOrder(const aOrder
  : TsgcTraderOrder);
begin
  DoQueryByClientId(aOrder, False);
end;

procedure TsgcTraderBroker_BinanceUSDM.DoCancelUnknown(const aClientOrderId,
  aReason: string);
var
  vOrder: TsgcTraderOrder;
  vPosition: TsgcTraderPosition;
  vFlat: Boolean;
  vText: string;
begin
  // Binance does not know the order as open: it was filled, canceled or
  // expired before the cancel arrived (USD-M expires the reduce only orders
  // of a position that closed). The order is reconciled by client order id,
  // the cancel is never resent.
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
    sgcTraderLog.Warn('Binance USD-M', vText);
    ReportMessage(bekInfo, vOrder.Symbol, vText);
  end;
  // back to the open status without a message, the query sets the final one
  ApplyCancelReject(aClientOrderId, '');
  DoQueryByClientId(vOrder, True);
end;

procedure TsgcTraderBroker_BinanceUSDM.DoCancelNotFound(const aClientOrderId,
  aSymbol: string);
var
  vOrder: TsgcTraderOrder;
begin
  // final so long ago that Binance no longer knows it
  if not Orders.TryGetByClientId(aClientOrderId, vOrder) or
    (vOrder.Status in [tosFilled, tosCanceled, tosRejected, tosExpired]) then
    Exit;
  vOrder.Status := tosCanceled;
  ApplyOrderUpdate(vOrder);
  ReportMessage(bekInfo, aSymbol, 'cancel: ' + aClientOrderId +
    ' already final (not found)');
end;

procedure TsgcTraderBroker_BinanceUSDM.DoQueryByClientId
  (const aOrder: TsgcTraderOrder; aAfterCancel: Boolean);
var
  vAfter: Boolean;
  vInstrument: TsgcTraderInstrument;
  vId, vSymbol, vKey, vParams: string;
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
  vParams := 'symbol=' + vInstrument.NativeSymbol + '&origClientOrderId=' + vId;
  vKey := 'GET /fapi/v1/order?origClientOrderId=' + vId + '&symbol=' +
    vInstrument.NativeSymbol;
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoWeight(CS_SGCTRADER_BINANCE_USDM_W_QUERY_ORDER)],
    procedure(aClient: TObject)
    var
      vOrder: TsgcTraderBinanceFuturesOrder;
      vUnknown: TsgcTraderBinanceUnknownSet;
    begin
      vUnknown := [];
      vOrder := sgcTraderBinanceFuturesParseOrder(DoFetch(aClient, vKey, 'GET',
        '/fapi/v1/order', vParams, True, True), BrokerId, Instruments,
        vUnknown);
      PostCommand(procedure
        begin
          ApplyOrderUpdate(vOrder.Order);
          // ... fills the order made while the user data stream was down
          DoCheckFills(vOrder.Order);
          if vAfter and (vOrder.Order.Status in [tosFilled, tosCanceled,
            tosRejected, tosExpired]) then
            ReportMessage(bekInfo, vSymbol, 'cancel: ' + vId +
              ' already final (' + sgcTraderEnumToStr
              (vOrder.Order.Status) + ')');
        end);
    end, procedure(E: Exception)
    var
      vError: TsgcTraderBinanceError;
      vReason: string;
    begin
      DoPenalize(E);
      vReason := DoErrorText(E);
      if DoVenueError(E, vError) and (vError.reason = berUnknownOrder) then
        PostCommand(procedure
          begin
            if vAfter then
              DoCancelNotFound(vId, vSymbol)
            else
              ApplyOrderNotFound(vId, 'Not found at Binance: ' + vReason);
          end)
      else
        PostCommand(procedure
          begin
            ApplyQueryFailed(vId, vReason);
          end);
    end));
end;

procedure TsgcTraderBroker_BinanceUSDM.DoUpdatePosition(const aSymbol: string;
aLeverage: Integer; aSetMode: Boolean; aMode: TsgcTraderMarginMode);
var
  vPositions: TArray<TsgcTraderPosition>;
  i: Integer;
begin
  vPositions := Positions;
  for i := 0 to High(vPositions) do
    if vPositions[i].Symbol = aSymbol then
    begin
      if aLeverage > 0 then
        vPositions[i].Leverage := aLeverage;
      if aSetMode then
        vPositions[i].MarginMode := aMode;
      ApplyPosition(vPositions[i]);
      Exit;
    end;
end;

procedure TsgcTraderBroker_BinanceUSDM.DoSetLeverage(const aSymbol: string;
aLeverage: Integer);
var
  vInstrument: TsgcTraderInstrument;
  vSymbol, vKey, vParams: string;
begin
  if (aLeverage < 1) or (aLeverage > CS_SGCTRADER_BINANCE_USDM_MAX_LEVERAGE)
  then
    raise EsgcTraderBroker.Create('Leverage ' + IntToStr(aLeverage) +
      ' is outside 1 to ' + IntToStr(CS_SGCTRADER_BINANCE_USDM_MAX_LEVERAGE));
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aSymbol);
  vSymbol := aSymbol;
  vParams := 'symbol=' + vInstrument.NativeSymbol + '&leverage=' +
    IntToStr(aLeverage);
  vKey := 'POST /fapi/v1/leverage?leverage=' + IntToStr(aLeverage) + '&symbol='
    + vInstrument.NativeSymbol;
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoWeight(CS_SGCTRADER_BINANCE_USDM_W_LEVERAGE)],
    procedure(aClient: TObject)
    var
      vLeverage: Integer;
    begin
      vLeverage := sgcTraderBinanceFuturesParseLeverage(DoFetch(aClient, vKey,
        'POST', '/fapi/v1/leverage', vParams, True, True)).Leverage;
      PostCommand(procedure
        begin
          DoUpdatePosition(vSymbol, vLeverage, False, tmmCross);
          ReportMessage(bekInfo, vSymbol, 'Leverage set to ' +
            IntToStr(vLeverage));
        end);
    end, DoRestError('Set leverage', aSymbol)));
end;

procedure TsgcTraderBroker_BinanceUSDM.DoSetMarginMode(const aSymbol: string;
aMode: TsgcTraderMarginMode);
var
  vInstrument: TsgcTraderInstrument;
  vSymbol, vKey, vParams, vName: string;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aSymbol);
  vSymbol := aSymbol;
  vName := sgcTraderBinanceUSDMMarginTypeName(aMode);
  vParams := 'symbol=' + vInstrument.NativeSymbol + '&marginType=' + vName;
  vKey := 'POST /fapi/v1/marginType?marginType=' + vName + '&symbol=' +
    vInstrument.NativeSymbol;
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoWeight(CS_SGCTRADER_BINANCE_USDM_W_MARGIN_TYPE)],
    procedure(aClient: TObject)
    var
      vError: TsgcTraderBinanceError;
    begin
      try
        if not sgcTraderBinanceFuturesParseAck(DoFetch(aClient, vKey, 'POST',
          '/fapi/v1/marginType', vParams, True, True), vError) then
          raise EsgcTraderBroker.Create(IntToStr(vError.Code) + ' ' +
            vError.Msg);
      except
        // ... -4046: the margin type is already the requested one
        on E: EsgcTraderBrokerHttp do
          if not(DoVenueError(E, vError) and
            (vError.Code = CS_SGCTRADER_BINANCE_USDM_NO_MARGIN_CHANGE)) then
            raise;
      end;
      PostCommand(procedure
        begin
          DoUpdatePosition(vSymbol, 0, True, aMode);
          ReportMessage(bekInfo, vSymbol, 'Margin mode set to ' +
            sgcTraderEnumToStr(aMode));
        end);
    end, DoRestError('Set margin mode', aSymbol)));
end;

end.
