{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Broker_Binance;

{$I sgcVer.inc}
{ Binance Spot adapter (TsgcTraderBroker_BinanceSpot).

  Phase 2.3b1 is the REST side: instruments (exchangeInfo), book snapshots
  for a resync (depth), candle history with paging (klines), reconcile
  (account and openOrders), place (POST /api/v3/order, newOrderRespType
  FULL), cancel (DELETE /api/v3/order by origClientOrderId), cancel all of a
  symbol with one request (DoSendCancelAll, the venue cancel all of
  CancelAll and KillSwitch, DELETE /api/v3/openOrders) and the query of an
  unknown order (GET /api/v3/order by origClientOrderId).

  Phase 2.3b2 is the WebSocket side: two TsgcWSAPI_Binance components, each
  with its own TsgcWebSocketClient (NotifyEvents neNoSync, raw messages,
  combined streams, WatchDog, Windows SChannel TLS, so no OpenSSL DLL).
  - Public: the market data only endpoint wss://data-stream.binance.vision
  (the component's own URL with TestNet). Streams of a subscription:
  <symbol>@depth@100ms (stBook), <symbol>@aggTrade (stTrades: one print
  per taker order and price, the same tape as @trade with fewer messages),
  <symbol>@kline_<interval> (stCandles) and <symbol>@ticker (stTicker, the
  24 hour ticker with last, bid, ask, change and volume once per second;
  @bookTicker only has the top of book, which the depth stream gives).
  - Private (with SetCredentials): Binance.UserStream through the WebSocket
  API (userDataStream.subscribe.signature on ws-api.binance.com, its own
  connection); the subscription answer (OnBinanceUserStreamSubscribed) is
  the private ready.
  Socket threads only call PushInbound: channel "pub" and "priv" (critical)
  with the venue message as received, "pubconn" and "privconn" with "up",
  "down", "ready" or "error <text>" for the connection events, so a
  recording replays them in order. DoHandleMessage routes every message
  with sgcTraderBinanceRoute and parses it with the TsgcTraderBinanceMarket
  of its symbol (cached per symbol on the engine worker).
  Book: policy bspBinanceSpot of sgcTrader_OrderBook (deltas buffered until
  the REST snapshot, then u <= lastUpdateId is dropped, the first event
  has U <= lastUpdateId + 1 <= u, the next ones U = previous u + 1, and a
  gap resyncs through the base). The snapshot is requested on every public
  connect for every book stream, and for a book subscribed while connected,
  after its SUBSCRIBE frame, so the stream is buffering when it arrives.
  Subscriptions after a reconnect: the component replays its own
  subscription list on every reconnect (WatchDog, and the serverShutdown
  and Binance.MaxConnectionAge recycles; Binance.Resubscribe is True). The
  adapter hands a stream to the component once (queued and sent by a
  TsgcTraderStreamPacer on the engine tick: batched, at most 4 frames in any
  1250 ms, so Binance never closes the connection for its message rate) and DoSubscribe ignores a stream the adapter
  already holds, so the DoResubscribeAll of the base after a reconnect
  sends nothing and no stream is doubled; a stream subscribed while
  disconnected waits in the adapter until the next "up". DoUnsubscribe
  removes the stream from the adapter and from the component.
  Private flow: "up" NotifyPrivateConnected; "ready" NotifyAuthenticated and
  NotifyPrivateReady (the base reconciles over REST); "down", and
  eventStreamTerminated on the user data stream, NotifyPrivateDisconnected
  (trading stops until the next reconcile) while the component subscribes
  again by itself, whose answer is a new "ready". serverShutdown on the user
  data stream ("serverShutdown event is sent when the server is about to
  shut down", "The T field indicates when the WebSocket session will be
  shut down", "Please establish a new connection as soon as possible",
  developers.binance.com, spot WebSocket API, General API Information,
  Connection events) rotates it make before break, the same path as the
  24 h limit: a second user data stream subscribes, the adapter switches to
  it on its "ready" (the base reconciles, trading stays allowed) and retires
  the old one. When the second connection fails, the old one keeps trading
  until the venue closes it, its "down" above reconnects it, and a new
  rotation is tried after CS_SGCTRADER_BINANCE_ROTATE_RETRY_MS.
  executionReport ApplyOrderUpdate (and ApplyFill for a trade),
  outboundAccountPosition ApplyBalance per asset, balanceUpdate adds its
  delta to the stored free balance (the outboundAccountPosition that
  follows carries the absolute values). serverShutdown on the market
  connection is reported (bekInfo); the component reconnects and the
  "down" and "up" items reset and resync the books.

  Capabilities: bcSpot, bcTestnet (TestNet, testnet.binance.vision through
  the BinanceOptions.TestNet of the sgcWebSockets client), client order ids
  up to 36 characters, no native amend (the base cancels and replaces),
  post only as LIMIT_MAKER, time in force GTC, IOC and FOK, market orders by
  base quantity. Stop and take profit orders and reduce only are refused.

  Threads: SetCredentials, TestNet and the base properties are set on the
  owner thread before Start.
  Every REST worker creates its own TsgcHTTP_API_Binance_Rest client; the
  API secret is only handed to those clients, never logged or stored.

  Request keys (see Adapter rules in sgcTrader_Broker) and the request
  weight of each request (bucket "weight", 6000 per minute; orders also
  take one from "orders10s", 100 per 10 s, and "orders1d", 200000 per day):
  - GET /api/v3/exchangeInfo (20)
  - GET /api/v3/depth?limit=1000&symbol=<native> (50)
  - GET /api/v3/klines?[endTime=<ms>&]interval=<i>&limit=<n>&symbol=<native>
  (2 per page, at most 1000 candles per page, pages walk back in time)
  - GET /api/v3/account (20) and GET /api/v3/openOrders (80, every symbol)
  - POST /api/v3/order?newClientOrderId=<id>&symbol=<native> (1)
  - DELETE /api/v3/order?origClientOrderId=<id>&symbol=<native> (1)
  - DELETE /api/v3/openOrders?symbol=<native> (1)
  - GET /api/v3/order?origClientOrderId=<id>&symbol=<native> (4)
  - GET /api/v3/time (1, server time sync)
  After every REST answer (success or HTTP error) the used counts of the
  response headers sync the limiter (sgcTraderBinanceSyncRateLimits:
  X-MBX-USED-WEIGHT-1M "weight", X-MBX-ORDER-COUNT-10S "orders10s",
  X-MBX-ORDER-COUNT-1D "orders1d"); an answer of RestFixtures has no
  headers and keeps the local accounting.

  Errors: the client raises EsgcHTTPAPIProtocolException (OnHTTPAPIException
  is left unassigned) and the fetch turns it into EsgcTraderBrokerHttp; 429
  and 418 penalize the limiter and the session (PenalizeHttp). Error -1021
  (timestamp outside recvWindow) syncs the server time with GET
  /api/v3/time (NotifyServerTime) and retries that request once, but only a
  request that is not an order: an order that fails with -1021 is rejected
  and the time is synced for the next one. An order is never resent: an
  answer of HTTP 5xx or a transport error (timeout) leaves it pending_new,
  the order timeout moves it to unknown and DoQueryOrder asks for it by
  client order id; -2013 (order does not exist) then ends it with
  ApplyOrderNotFound and any other failure with ApplyQueryFailed. A 4xx
  answer, a rate limit wait that timed out and Stop reject it at once. }

interface

uses
  System.SysUtils, System.Classes, System.SyncObjs, System.JSON,
  System.StrUtils, System.Generics.Collections,
  // sgc
  sgcWebSocket_Types, sgcTCP_Classes, sgcWebSocket_Classes,
  sgcWebSocket_Classes_Indy, sgcWebSocket,
  sgcWebSocket_APIs,
  sgcHTTP_API, sgcHTTP_API_Binance, sgcTrader_Decimal, sgcTrader_Types,
  sgcTrader_Instruments, sgcTrader_OrderBook, sgcTrader_Candles,
  sgcTrader_RateLimit, sgcTrader_Clock,
  sgcTrader_Broker, sgcTrader_Timeouts, sgcTrader_Binance_Parse, sgcTrader_Log;

const
  CS_SGCTRADER_BINANCE_SPOT_CLIENT_ID_LEN = 36;
  CS_SGCTRADER_BINANCE_DEPTH_LIMIT = 1000;
  CS_SGCTRADER_BINANCE_KLINES_LIMIT = 1000;
  { trades per page of GET /api/v3/myTrades and the most pages read for the
    fills of one order made while the user data stream was down }
  CS_SGCTRADER_BINANCE_MY_TRADES_LIMIT = 1000;
  CS_SGCTRADER_BINANCE_MAX_FILL_PAGES = 10;
  { the server time is synced at Start (public market data or keyed), after
    a reconnect of the market streams and then every 30 minutes }
  CS_SGCTRADER_BINANCE_TIME_RESYNC_MS = 30 * 60 * 1000;
  { the WatchDog of every connection: the first retry 2 s after the
    disconnect, then 4, 8 and 15 s (see sgcTraderBinanceSetWatchDog) }
  CS_SGCTRADER_BINANCE_RECONNECT_FIRST_S = 2;
  CS_SGCTRADER_BINANCE_RECONNECT_MAX_S = 15;
  CS_SGCTRADER_BINANCE_RECV_WINDOW = 5000;
  CS_SGCTRADER_BINANCE_BUCKET_WEIGHT = 'weight';
  CS_SGCTRADER_BINANCE_BUCKET_ORDERS_10S = 'orders10s';
  CS_SGCTRADER_BINANCE_BUCKET_ORDERS_1D = 'orders1d';
  { request weights of Binance Spot }
  CS_SGCTRADER_BINANCE_W_EXCHANGE_INFO = 20;
  CS_SGCTRADER_BINANCE_W_DEPTH_1000 = 50;
  CS_SGCTRADER_BINANCE_W_KLINES = 2;
  CS_SGCTRADER_BINANCE_W_ACCOUNT = 20;
  CS_SGCTRADER_BINANCE_W_COMMISSION = 20;
  CS_SGCTRADER_BINANCE_W_OPEN_ORDERS_ALL = 80;
  CS_SGCTRADER_BINANCE_W_ORDER = 1;
  CS_SGCTRADER_BINANCE_W_CANCEL = 1;
  CS_SGCTRADER_BINANCE_W_CANCEL_ALL = 1;
  CS_SGCTRADER_BINANCE_W_QUERY_ORDER = 4;
  { GET /api/v3/myTrades with orderId }
  CS_SGCTRADER_BINANCE_W_MY_TRADES_ORDER = 5;
  CS_SGCTRADER_BINANCE_W_TIME = 1;
  { inbound channels (see the WebSocket side above) }
  CS_SGCTRADER_BINANCE_CH_PUBLIC = 'pub';
  CS_SGCTRADER_BINANCE_CH_PRIVATE = 'priv';
  CS_SGCTRADER_BINANCE_CH_PUBLIC_CONN = 'pubconn';
  CS_SGCTRADER_BINANCE_CH_PRIVATE_CONN = 'privconn';
  CS_SGCTRADER_BINANCE_CONN_UP = 'up';
  CS_SGCTRADER_BINANCE_CONN_DOWN = 'down';
  CS_SGCTRADER_BINANCE_CONN_READY = 'ready';
  CS_SGCTRADER_BINANCE_CONN_ERROR = 'error ';
  { a graceful close of the peer: a disconnect, its down item follows }
  CS_SGCTRADER_BINANCE_CONN_CLOSED = 'closed ';
  CS_SGCTRADER_BINANCE_MARKET_WS_URL = 'wss://data-stream.binance.vision';
  CS_SGCTRADER_BINANCE_DEPTH_CAPACITY = 64;
  { market data connection: Binance closes it above 5 incoming messages per
    second (PING and PONG frames included) and holds at most 1024 streams
    on it. The adapter writes at most 4 SUBSCRIBE or UNSUBSCRIBE frames in
    any 1250 ms (TsgcTraderStreamPacer), so jitter on the way cannot pack 5
    of them into one second and a PONG still fits, up to 50 streams a frame }
  CS_SGCTRADER_BINANCE_WS_MAX_MESSAGES = 4;
  CS_SGCTRADER_BINANCE_WS_WINDOW_MS = 1250;
  CS_SGCTRADER_BINANCE_WS_BATCH = 50;
  CS_SGCTRADER_BINANCE_MAX_STREAMS = 1024;
  { streams per frame of the component's own replay after a reconnect }
  CS_SGCTRADER_BINANCE_REPLAY_BATCH = 100;
  { Binance closes every stream connection at 24 h ("A single connection is
    only valid for 24 hours", developers.binance.com, spot WebSocket Streams
    and USD-M futures WebSocket Market Streams, Connect) and announces a
    planned close with serverShutdown (spot WebSocket Streams and WebSocket
    API, General API Information): the adapters
    rotate the connection, make before break, this long after its connect
    (23 h 50 m) }
  CS_SGCTRADER_BINANCE_ROTATE_AFTER_MS = 85800000;
  { a rotation whose new connection has not delivered by then is abandoned }
  CS_SGCTRADER_BINANCE_ROTATE_TIMEOUT_MS = 15000;
  { a switch waits at most this long for the old stream to catch up with the
    first depth event of the new one }
  CS_SGCTRADER_BINANCE_ROTATE_CATCHUP_MS = 3000;
  { after the switch the repeats of the old stream are dropped this long }
  CS_SGCTRADER_BINANCE_ROTATE_FILTER_MS = 10000;
  { an abandoned rotation of a live connection is tried again after this }
  CS_SGCTRADER_BINANCE_ROTATE_RETRY_MS = 60000;
  { channel suffix of the second connection slot of a stream connection }
  CS_SGCTRADER_BINANCE_CH_SLOT2 = '2';

type
  { make before break rotation of one stream connection (engine worker
    only): the adapter opens a second connection in the other slot, holds
    what it delivers and switches to it once it delivers and the old stream
    caught up with its first depth event. While the two overlap, and for
    CS_SGCTRADER_BINANCE_ROTATE_FILTER_MS after the switch, the Accept
    functions drop what the other connection already delivered: depth by
    update id, trades by trade id, the rest by event time }
  TsgcTraderBinanceRotation = class
  private
    FLastSeq: TDictionary<string, Int64>;
    FFirstPrev: TDictionary<string, Int64>;
    FLastTrade: TDictionary<string, Int64>;
    FLastTime: TDictionary<string, Int64>;
    FHeld: TList<string>;
    FActive: Boolean;
    FFiltering: Boolean;
    FFilterUntil: Int64;
    procedure DoClear;
    function DoAccept(aMap: TDictionary<string, Int64>; const aKey: string;
      aValue: Int64; aStrict: Boolean): Boolean;
  public
    { slot of the current connection, 0 or 1 }
    Slot: Integer;
    { local ms of the up of the current connection, 0 while it is down }
    ConnectedMs: Int64;
    StartMs: Int64;
    NextUpMs: Int64;
    DeliveredMs: Int64;
    { the old connection went down while the rotation runs }
    OldDown: Boolean;
    Reason: string;
    { sorted stream names the new connection subscribed on its up }
    Names: TArray<string>;
    constructor Create;
    destructor Destroy; override;
    class function SlotChannel(const aBase: string; aSlot: Integer)
      : string; static;
    class function SplitChannel(const aChannel: string; out aBase: string)
      : Integer; static;
    procedure Start(aNowMs: Int64; const aReason: string);
    { switched to the new connection, or abandoned }
    procedure Finish(aNowMs: Int64; aSwitched: Boolean);
    procedure Expire(aNowMs: Int64);
    procedure Hold(const aRaw: string);
    function TakeHeld: TArray<string>;
    procedure NoteFirstDepth(const aSymbol: string; aPrevId: Int64);
    function CaughtUp: Boolean;
    function AcceptDepth(const aSymbol: string; aLastId: Int64): Boolean;
    function AcceptTrade(const aKey: string; aTradeId: Int64): Boolean;
    function AcceptTime(const aKey: string; aTime: Int64): Boolean;
    function Sent(const aName: string): Boolean;
    property Active: Boolean read FActive;
    property Filtering: Boolean read FFiltering;
  end;

  TsgcTraderBroker_BinanceSpot = class(TsgcTraderBroker)
  private type
    TStreamEntry = record
      Symbol: string;
      Stream: TsgcTraderStream;
      { handed to the component, which replays it after a reconnect }
      Sent: Boolean;
    end;

    { owns one client and its API component; its socket events reach the
      engine only while its generation is the current one of its side, so
      a stopped or replaced client cannot report into a newer connection
      (events: socket threads; the rest: engine worker or destructor) }
    TSink = class
    private
      FBroker: TsgcTraderBroker_BinanceSpot;
      FWS: TsgcWSAPI_Binance;
      FClient: TsgcWebSocketClient;
      FPrivate: Boolean;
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
      procedure OnUserStreamSubscribed(Sender: TObject;
        SubscriptionId: Integer);
      procedure OnBeforeWatchDog(Sender: TObject; var Handled: Boolean);
    public
      destructor Destroy; override;
    end;
  private
    FCredLock: TCriticalSection;
    { engine worker: the API component and client of the current sink of
      each side }
    FPublicWS: TsgcWSAPI_Binance;
    FPublicClient: TsgcWebSocketClient;
    FPrivateWS: TsgcWSAPI_Binance;
    FPrivateClient: TsgcWebSocketClient;
    FPublicSink: TSink;
    FPrivateSink: TSink;
    { stopped sinks, freed once their stop has completed (DoTick) or by
      the destructor }
    FRetired: TsgcTraderRetiredSinks;
    { connection generation of each side: the engine worker changes it with
      TInterlocked, the socket threads read it }
    FPublicGen: array [0 .. 1] of Integer;
    FPrivateGen: array [0 .. 1] of Integer;
    { make before break rotation of each side and its new connection while
      one runs (engine worker only) }
    FPublicRot: TsgcTraderBinanceRotation;
    FPrivateRot: TsgcTraderBinanceRotation;
    FPublicNext: TSink;
    FPrivateNext: TSink;
    FPublicURL: string;
    { engine worker only }
    FStreams: TDictionary<string, TStreamEntry>;
    { account fee rates by native symbol: [maker, taker] once read, empty
      while the request runs (engine thread) }
    FFees: TDictionary<string, TArray<TsgcTraderDecimal>>;
    FMarkets: TList<TsgcTraderBinanceMarket>;
    FDepth: TsgcTraderBinanceDepthUpdate;
    FPublicUp: Boolean;
    FPacer: TsgcTraderStreamPacer;
    FInSendPending: Boolean;
    FPrivateUp: Boolean;
    FApiKey: string;
    FApiSecret: string;
    FTestNet: Boolean;
    { engine worker only: when the next periodic server time sync is due,
      and whether the market streams were up since Start (a later up is a
      reconnect) }
    FTimeSyncDue: Int64;
    FPublicSeen: Boolean;
    { engine worker only: the trades applied (order id:trade id) and the
      quantity they add up to per order id, from the push, the order answer
      or GET /api/v3/myTrades }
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
    function DoErrorText(E: Exception): string;
    procedure DoPenalize(E: Exception);
    function DoRestError(const aWhat, aSymbol: string): TsgcTraderRestError;
    { True: the venue answered the request with a definite refusal (4xx)
      or it was never sent; False: its outcome is unknown }
    function DoIsDefinite(E: Exception): Boolean;
    procedure DoOrderError(const aClientOrderId, aSymbol: string; E: Exception);
    procedure DoCandlePage(const aSymbol, aNative: string;
      aInterval: TsgcTraderInterval; aEndTime: Int64; aRemaining: Integer);
    procedure DoCancelAllVenueSend(const aGroupSymbol: string;
      const aIds: TArray<string>);
    function DoCreateSink(aPrivate: Boolean; aSlot: Integer): TSink;
    procedure DoRetire(var aSink: TSink);
    function DoRot(aPrivate: Boolean): TsgcTraderBinanceRotation;
    procedure DoStartRotation(aPrivate: Boolean; const aReason: string);
    procedure DoSubscribeNext;
    procedure DoHandleNext(aPrivate, aConn: Boolean; const aRaw: string);
    procedure DoTrySwitch(aPrivate: Boolean);
    procedure DoSwitch(aPrivate: Boolean);
    procedure DoAbandon(aPrivate: Boolean; const aReason: string);
    procedure DoTickRotation(aPrivate: Boolean; aNowMs: Int64);
    function DoCheckAuth(const aText: string): Boolean;
    { socket threads, through a current sink: they only queue }
    procedure DoSocketPush(const aChannel, aRaw: string; aCritical: Boolean);
    { engine worker }
    function DoMarketOf(const aRoute: TsgcTraderBinanceRoute;
      out aMarket: TsgcTraderBinanceMarket): Boolean;
    procedure DoSendPending;
    procedure DoPacedSend(aSubscribe: Boolean; const aNames: TArray<string>);
    procedure DoHandlePublic(const aRaw: string);
    procedure DoHandlePrivate(const aRaw: string);
    procedure DoHandlePublicConn(const aRaw: string);
    procedure DoHandlePrivateConn(const aRaw: string);
    procedure DoPrivateDown(const aReason: string);
    procedure DoApplyBalanceDelta(const aDelta: TsgcTraderBinanceBalanceDelta);
  protected
    { tests, before the connect: the market stream URL instead of the venue
      (a local listener); '' is the venue }
    property PublicURL: string read FPublicURL write FPublicURL;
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
    procedure DoResyncBook(const aSymbol: string); override;
    function DoDropPublic: Boolean; override;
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
      HasCredentials is True when both are set. They are only handed to the
      REST clients (and later the WebSocket API), never logged or stored. }
    procedure SetCredentials(const aApiKey, aApiSecret: string);
    { owner thread, before Start: testnet.binance.vision instead of
      api.binance.com }
    property TestNet: Boolean read FTestNet write FTestNet;
  end;

  { the parameters of POST /api/v3/order without timestamp and recvWindow:
    symbol, side, type (MARKET, LIMIT or LIMIT_MAKER for post only),
    timeInForce (LIMIT only), quantity (base units), price (limit),
    newClientOrderId and newOrderRespType=FULL. Raises EsgcTraderBroker for
    an order Binance Spot cannot place. }
function sgcTraderBinanceSpotOrderParams(const aOrder: TsgcTraderOrder;
  const aInstrument: TsgcTraderInstrument): string;
{ the binance interval name of aInterval (1s, 1m ... 1w, 1M) }
function sgcTraderBinanceIntervalName(aInterval: TsgcTraderInterval): string;
{ the reconnect policy of every Binance connection (spot and USD-M), on the
  WatchDog of its component: exponential backoff from 2 s, doubled after
  every failed attempt and capped at 15 s (2, 4, 8, 15, 15 ...), no attempt
  limit. A successful connect stops the WatchDog, which resets the backoff,
  so the next disconnect retries after 2 s again. One connection that never
  comes back tries 22 times in 5 minutes, far below the 300 connections per
  5 minutes per IP that Binance allows }
procedure sgcTraderBinanceSetWatchDog(aWatchDog: TsgcWSWatchDogClient_Options);
{ "serverTime" of GET /api/v3/time; raises EsgcTraderBinance when absent }
function sgcTraderBinanceParseServerTime(const aBody: string): Int64;
{ the market stream of a subscription: <native lower case>@depth@100ms
  (stBook), @aggTrade (stTrades), @kline_<interval> (stCandles) or @ticker
  (stTicker) }
function sgcTraderBinanceStreamName(const aNativeSymbol: string;
  aStream: TsgcTraderStream; aInterval: TsgcTraderInterval): string;
{ syncs the buckets "weight", "orders10s" and "orders1d" of aLimiter with
  X-MBX-USED-WEIGHT-1M, X-MBX-ORDER-COUNT-10S and X-MBX-ORDER-COUNT-1D of a
  REST answer ("Name: value" or "Name=value" lines, names in any case);
  returns how many buckets it synced }
function sgcTraderBinanceSyncRateLimits(aLimiter: TsgcTraderRateLimiter;
  aHeaders: TStrings): Integer;

{ True when aText is a definite authentication answer of Binance (400 -1100,
  401 -2014 or -2015): aReason is the venue's message, never the request }
function sgcTraderBinanceAuthError(const aText: string;
  out aReason: string): Boolean;

implementation

uses
  // sgc
  sgcWebSocket_Client_Base;

const
  { longest wait of the destructor for a start or stop thread of a client }
  CS_SGCTRADER_BINANCE_QUIESCE_MS = 30000;

type
  { the market data only endpoint for binance.com (see the WebSocket side) }
  TsgcTraderBinanceSpotWS = class(TsgcWSAPI_Binance)
  private
    FURL: string;
  protected
    function GetURL: string; override;
  public
    property NotifyEvents;
  end;

  { the client of a sink: TsgcTraderWSClient tracks its start and stop
    requests }
  TsgcTraderBinanceSpotClient = class(TsgcTraderWSClient)
  end;

  { the depth levels of the parser passed as open arrays without a copy }
  TsgcTraderBinanceLevels = array [0 .. $FFFFFF] of TsgcTraderBookLevel;
  PsgcTraderBinanceLevels = ^TsgcTraderBinanceLevels;

  { exposes the signed and public requests of the sgcWebSockets client
    with exact parameter strings (prices and quantities stay decimals) }
  TsgcTraderBinanceSpotRestClient = class(TsgcHTTP_API_Binance_Rest)
  public
    function Send(const aMethod, aPath, aParams: string;
      aSigned: Boolean): string;
  end;

function TsgcTraderBinanceSpotRestClient.Send(const aMethod, aPath,
  aParams: string; aSigned: Boolean): string;
begin
  if not aSigned then
    Result := DoHTTP_GET(aPath, aParams)
  else if aMethod = 'POST' then
    Result := DoHTTP_POST_HMAC256(aPath, aParams, True)
  else if aMethod = 'DELETE' then
    Result := DoHTTP_DELETE_HMAC256(aPath, aParams)
  else
    Result := DoHTTP_GET_HMAC256(aPath, aParams);
end;

function sgcTraderBinanceSpotOrderParams(const aOrder: TsgcTraderOrder;
  const aInstrument: TsgcTraderInstrument): string;
const
  CS_SIDE: array [TsgcTraderSide] of string = ('BUY', 'SELL');
  CS_TIF: array [TsgcTraderTimeInForce] of string = ('GTC', 'IOC', 'FOK', '');
begin
  if aOrder.ReduceOnly then
    raise EsgcTraderBroker.Create
      ('Reduce only is not available on Binance Spot');
  if aOrder.Qty.Sign <= 0 then
    raise EsgcTraderBroker.Create('The quantity must be positive');
  if (aOrder.ClientOrderId = '') or
    (Length(aOrder.ClientOrderId) > CS_SGCTRADER_BINANCE_SPOT_CLIENT_ID_LEN)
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
        if aOrder.TimeInForce = ttfPostOnly then
          Result := Result + '&type=LIMIT_MAKER'
        else
          Result := Result + '&type=LIMIT&timeInForce=' +
            CS_TIF[aOrder.TimeInForce];
        Result := Result + '&quantity=' + aOrder.Qty.ToString + '&price=' +
          aOrder.Price.ToString;
      end;
  else
    raise EsgcTraderBroker.Create
      ('Only market and limit orders are available on Binance Spot');
  end;
  Result := Result + '&newClientOrderId=' + aOrder.ClientOrderId +
    '&newOrderRespType=FULL';
end;

function sgcTraderBinanceIntervalName(aInterval: TsgcTraderInterval): string;
const
  CS_NAMES: array [TsgcTraderInterval] of string = ('1s', '1m', '3m', '5m',
    '15m', '30m', '1h', '2h', '4h', '6h', '12h', '1d', '1w', '1M');
begin
  Result := CS_NAMES[aInterval];
end;

procedure sgcTraderBinanceSetWatchDog(aWatchDog: TsgcWSWatchDogClient_Options);
begin
  aWatchDog.Interval := CS_SGCTRADER_BINANCE_RECONNECT_FIRST_S;
  aWatchDog.MaxInterval := CS_SGCTRADER_BINANCE_RECONNECT_MAX_S;
  aWatchDog.Backoff := wdbExponential;
  aWatchDog.BackoffMultiplier := 2;
  aWatchDog.Jitter := 0;
  aWatchDog.Attempts := 0;
  aWatchDog.Enabled := True;
end;

function sgcTraderBinanceParseServerTime(const aBody: string): Int64;
var
  vValue: TJSONValue;
begin
  vValue := TJSONObject.ParseJSONValue(aBody);
  try
    if not(vValue is TJSONObject) or not TJSONObject(vValue)
      .TryGetValue<Int64>('serverTime', Result) then
      raise EsgcTraderBinance.Create('No serverTime in ' + aBody);
  finally
    vValue.Free;
  end;
end;

function TsgcTraderBinanceSpotWS.GetURL: string;
begin
  if FURL <> '' then
    Result := FURL
  else if Binance.TestNet or Binance.BinanceUS then
    Result := inherited GetURL
  else if Binance.UseCombinedStreams then
    Result := CS_SGCTRADER_BINANCE_MARKET_WS_URL + '/stream'
  else
    Result := CS_SGCTRADER_BINANCE_MARKET_WS_URL + '/ws';
end;

function sgcTraderBinanceStreamName(const aNativeSymbol: string;
  aStream: TsgcTraderStream; aInterval: TsgcTraderInterval): string;
begin
  Result := LowerCase(aNativeSymbol);
  case aStream of
    stBook:
      Result := Result + '@depth@100ms';
    stTrades:
      Result := Result + '@aggTrade';
    stCandles:
      Result := Result + '@kline_' + sgcTraderBinanceIntervalName(aInterval);
  else
    Result := Result + '@ticker';
  end;
end;

function sgcTraderBinanceSyncRateLimits(aLimiter: TsgcTraderRateLimiter;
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
    else if vName = 'X-MBX-ORDER-COUNT-1D' then
      vBucket := CS_SGCTRADER_BINANCE_BUCKET_ORDERS_1D
    else
      Continue;
    if not TryStrToInt(Trim(Copy(vLine, j + 1, MaxInt)), vUsed) then
      Continue;
    aLimiter.Sync(vBucket, vUsed);
    Inc(Result);
  end;
end;

{ TsgcTraderBroker_BinanceSpot }

constructor TsgcTraderBroker_BinanceSpot.Create(const aBrokerId,
  aProfile: string; const aTimeSource: TsgcTraderTimeSource);
begin
  inherited Create(aBrokerId, aProfile, aTimeSource);
  FCredLock := TCriticalSection.Create;
  SetCapabilities([bcSpot, bcTestnet], CS_SGCTRADER_BINANCE_SPOT_CLIENT_ID_LEN);
  RateLimiter.AddBucket(CS_SGCTRADER_BINANCE_BUCKET_WEIGHT, 6000, 60000);
  RateLimiter.AddBucket(CS_SGCTRADER_BINANCE_BUCKET_ORDERS_10S, 100, 10000);
  RateLimiter.AddBucket(CS_SGCTRADER_BINANCE_BUCKET_ORDERS_1D, 200000,
    86400000);
  FStreams := TDictionary<string, TStreamEntry>.Create;
  FFees := TDictionary < string, TArray < TsgcTraderDecimal >>.Create;
  FPublicRot := TsgcTraderBinanceRotation.Create;
  FPrivateRot := TsgcTraderBinanceRotation.Create;
  FPacer := TsgcTraderStreamPacer.Create(CS_SGCTRADER_BINANCE_WS_MAX_MESSAGES,
    CS_SGCTRADER_BINANCE_WS_WINDOW_MS, CS_SGCTRADER_BINANCE_WS_BATCH,
    DoPacedSend, function: Int64
    begin
      Result := Int64(TThread.GetTickCount64);
    end);
  FMarkets := TList<TsgcTraderBinanceMarket>.Create;
  FRetired := TsgcTraderRetiredSinks.Create;
  FDepth.Init(CS_SGCTRADER_BINANCE_DEPTH_CAPACITY);
  FFillIds := TDictionary<string, Boolean>.Create;
  FFillQty := TDictionary<string, TsgcTraderDecimal>.Create;
end;

destructor TsgcTraderBroker_BinanceSpot.Destroy;
begin
  inherited;
  // ... Stop (inherited) retires them on the engine worker; a broker that was
  // ... never started may still hold none or one. Freeing a retired sink
  // ... waits for the start and stop threads of its client
  DoRetire(FPrivateSink);
  DoRetire(FPublicSink);
  DoRetire(FPrivateNext);
  DoRetire(FPublicNext);
  FRetired.Free;
  FPublicRot.Free;
  FPrivateRot.Free;
  FMarkets.Free;
  FStreams.Free;
  FFees.Free;
  FPacer.Free;
  FCredLock.Free;
  FFillQty.Free;
  FFillIds.Free;
end;

procedure TsgcTraderBroker_BinanceSpot.SetCredentials(const aApiKey,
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

function TsgcTraderBroker_BinanceSpot.DoWeight(aWeight: Integer)
  : TsgcTraderRateCost;
begin
  Result := TsgcTraderRateCost.Create
    (CS_SGCTRADER_BINANCE_BUCKET_WEIGHT, aWeight);
end;

function TsgcTraderBroker_BinanceSpot.DoSignedParams(const aParams
  : string): string;
begin
  Result := aParams;
  if Result <> '' then
    Result := Result + '&';
  Result := Result + 'timestamp=' + IntToStr(Clock.ServerNow) + '&recvWindow=' +
    IntToStr(CS_SGCTRADER_BINANCE_RECV_WINDOW);
end;

function TsgcTraderBroker_BinanceSpot.DoFetchOnce(aClient: TObject;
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
          Result := TsgcTraderBinanceSpotRestClient(aRestClient).Send(vMethod,
            vPath, vSend, aSigned);
        finally
          // ... the used weight and order counts of the venue, also on an
          // ... HTTP error
          sgcTraderBinanceSyncRateLimits(RateLimiter,
            TsgcTraderBinanceSpotRestClient(aRestClient).LastResponseHeaders);
        end;
      except
        on E: EsgcHTTPAPIProtocolException do
          raise EsgcTraderBrokerHttp.Create(E.ErrorCode, E.RetryAfterMs,
            E.ErrorMessage);
      end;
    end);
end;

function TsgcTraderBroker_BinanceSpot.DoFetch(aClient: TObject;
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
      if not(aRetryTimestamp and sgcTraderBinanceParseError(E.Body, vError) and
        (vError.Reason = berTimestamp)) then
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

procedure TsgcTraderBroker_BinanceSpot.DoSyncServerTime(aClient: TObject);
var
  vSend, vRecv: Int64;
  vWait: Integer;
  vBody: string;
begin
  // ... local accounting of the extra request, never blocks
  RateLimiter.TryAcquire([DoWeight(CS_SGCTRADER_BINANCE_W_TIME)], vWait);
  vSend := Clock.LocalNow;
  vBody := DoFetchOnce(aClient, 'GET /api/v3/time', 'GET', '/api/v3/time',
    '', False);
  vRecv := Clock.LocalNow;
  NotifyServerTime(vSend, sgcTraderBinanceParseServerTime(vBody), vRecv);
end;

procedure TsgcTraderBroker_BinanceSpot.DoScheduleTimeSync;
begin
  // ... public market data has no signed request whose -1021 would sync the
  // ... clock, and the latency of the exchange event times needs the offset
  FTimeSyncDue := Clock.LocalNow + CS_SGCTRADER_BINANCE_TIME_RESYNC_MS;
  DoRequestTimeSync;
end;

procedure TsgcTraderBroker_BinanceSpot.DoRequestTimeSync;
begin
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight(CS_SGCTRADER_BINANCE_W_TIME)],
    procedure(aClient: TObject)
    begin
      DoSyncServerTime(aClient);
    end, DoRestError('Server time', '')));
end;

function TsgcTraderBroker_BinanceSpot.DoErrorText(E: Exception): string;
var
  vError: TsgcTraderBinanceError;
begin
  if E is EsgcTraderBrokerHttp then
  begin
    Result := 'HTTP ' + IntToStr(EsgcTraderBrokerHttp(E).Status);
    if sgcTraderBinanceParseError(EsgcTraderBrokerHttp(E).Body, vError) then
      Result := Result + ' ' + IntToStr(vError.Code) + ' ' + vError.Msg;
  end
  else
    Result := E.Message;
end;

procedure TsgcTraderBroker_BinanceSpot.DoPenalize(E: Exception);
begin
  if E is EsgcTraderBrokerHttp then
    PenalizeHttp(EsgcTraderBrokerHttp(E).Status, EsgcTraderBrokerHttp(E)
      .RetryAfterMs);
end;

function TsgcTraderBroker_BinanceSpot.DoRestError(const aWhat, aSymbol: string)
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

function TsgcTraderBroker_BinanceSpot.DoIsDefinite(E: Exception): Boolean;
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

procedure TsgcTraderBroker_BinanceSpot.DoOrderError(const aClientOrderId,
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
  if (E is EsgcTraderBrokerHttp) and sgcTraderBinanceParseError
    (EsgcTraderBrokerHttp(E).Body, vError) and (vError.Reason = berTimestamp)
  then
    DoRequestTimeSync;
  PostCommand(procedure
    begin
      ApplyOrderReject(vId, vReason);
    end);
end;

function sgcTraderBinanceAuthError(const aText: string;
out aReason: string): Boolean;
const
  CS_CODES: array [0 .. 2] of string = ('-2014', '-2015', '-1100');
  CS_MSG: array [0 .. 1] of string = ('"msg":"', '"msg": "');
var
  vText: string;
  i, vPos, vEnd: Integer;
begin
  Result := False;
  aReason := '';
  vText := StringReplace(aText, ' ', '', [rfReplaceAll]);
  for i := Low(CS_CODES) to High(CS_CODES) do
    if Pos('"code":' + CS_CODES[i], vText) > 0 then
    begin
      Result := True;
      aReason := 'Binance error ' + CS_CODES[i];
      Break;
    end;
  if not Result then
  begin
    // ... a 401 without a body is an authentication answer too
    Result := (Pos('401', aText) > 0) and (Pos('Unauthorized', aText) > 0);
    if Result then
      aReason := 'Binance HTTP 401 Unauthorized';
    Exit;
  end;
  // ... the venue's message only, never the request: it may carry the key
  for i := Low(CS_MSG) to High(CS_MSG) do
  begin
    vPos := Pos(CS_MSG[i], aText);
    if vPos > 0 then
    begin
      Inc(vPos, Length(CS_MSG[i]));
      vEnd := PosEx('"', aText, vPos);
      if vEnd > vPos then
        aReason := aReason + ': ' + Copy(aText, vPos, vEnd - vPos);
      Break;
    end;
  end;
end;

{ TsgcTraderBinanceRotation }

constructor TsgcTraderBinanceRotation.Create;
begin
  inherited Create;
  FLastSeq := TDictionary<string, Int64>.Create;
  FFirstPrev := TDictionary<string, Int64>.Create;
  FLastTrade := TDictionary<string, Int64>.Create;
  FLastTime := TDictionary<string, Int64>.Create;
  FHeld := TList<string>.Create;
end;

destructor TsgcTraderBinanceRotation.Destroy;
begin
  FHeld.Free;
  FLastTime.Free;
  FLastTrade.Free;
  FFirstPrev.Free;
  FLastSeq.Free;
  inherited;
end;

class function TsgcTraderBinanceRotation.SlotChannel(const aBase: string;
aSlot: Integer): string;
begin
  if aSlot = 1 then
    Result := aBase + CS_SGCTRADER_BINANCE_CH_SLOT2
  else
    Result := aBase;
end;

class function TsgcTraderBinanceRotation.SplitChannel(const aChannel: string;
out aBase: string): Integer;
begin
  if EndsStr(CS_SGCTRADER_BINANCE_CH_SLOT2, aChannel) then
  begin
    aBase := Copy(aChannel, 1, Length(aChannel) - 1);
    Result := 1;
  end
  else
  begin
    aBase := aChannel;
    Result := 0;
  end;
end;

procedure TsgcTraderBinanceRotation.DoClear;
begin
  FLastSeq.Clear;
  FFirstPrev.Clear;
  FLastTrade.Clear;
  FLastTime.Clear;
  FHeld.Clear;
end;

function TsgcTraderBinanceRotation.DoAccept(aMap: TDictionary<string, Int64>;
const aKey: string; aValue: Int64; aStrict: Boolean): Boolean;
var
  vLast: Int64;
begin
  if aMap.TryGetValue(aKey, vLast) then
  begin
    if aStrict then
      Result := aValue > vLast
    else
      Result := aValue >= vLast;
  end
  else
    Result := True;
  if Result then
    aMap.AddOrSetValue(aKey, aValue);
end;

procedure TsgcTraderBinanceRotation.Start(aNowMs: Int64; const aReason: string);
begin
  DoClear;
  Names := nil;
  FActive := True;
  FFiltering := True;
  StartMs := aNowMs;
  NextUpMs := 0;
  DeliveredMs := 0;
  OldDown := False;
  Reason := aReason;
end;

procedure TsgcTraderBinanceRotation.Finish(aNowMs: Int64; aSwitched: Boolean);
begin
  FHeld.Clear;
  FFirstPrev.Clear;
  if FActive and aSwitched then
  begin
    Slot := 1 - Slot;
    ConnectedMs := NextUpMs;
    FFilterUntil := aNowMs + CS_SGCTRADER_BINANCE_ROTATE_FILTER_MS;
  end
  else
    FFilterUntil := 0;
  FActive := False;
  Expire(aNowMs);
end;

procedure TsgcTraderBinanceRotation.Expire(aNowMs: Int64);
begin
  if FFiltering and not FActive and (aNowMs >= FFilterUntil) then
  begin
    FFiltering := False;
    DoClear;
  end;
end;

procedure TsgcTraderBinanceRotation.Hold(const aRaw: string);
begin
  FHeld.Add(aRaw);
end;

function TsgcTraderBinanceRotation.TakeHeld: TArray<string>;
begin
  Result := FHeld.ToArray;
  FHeld.Clear;
end;

procedure TsgcTraderBinanceRotation.NoteFirstDepth(const aSymbol: string;
aPrevId: Int64);
begin
  if not FFirstPrev.ContainsKey(aSymbol) then
    FFirstPrev.Add(aSymbol, aPrevId);
end;

function TsgcTraderBinanceRotation.CaughtUp: Boolean;
var
  vPair: TPair<string, Int64>;
  vLast: Int64;
begin
  // ... every book of the old stream has a first depth event on the new one
  // ... and the old stream reached the event before it
  for vPair in FLastSeq do
    if not FFirstPrev.ContainsKey(vPair.Key) then
      Exit(False);
  for vPair in FFirstPrev do
    if not FLastSeq.TryGetValue(vPair.Key, vLast) or (vLast < vPair.Value) then
      Exit(False);
  Result := True;
end;

function TsgcTraderBinanceRotation.AcceptDepth(const aSymbol: string;
aLastId: Int64): Boolean;
begin
  Result := DoAccept(FLastSeq, aSymbol, aLastId, True);
end;

function TsgcTraderBinanceRotation.AcceptTrade(const aKey: string;
aTradeId: Int64): Boolean;
begin
  Result := DoAccept(FLastTrade, aKey, aTradeId, True);
end;

function TsgcTraderBinanceRotation.AcceptTime(const aKey: string;
aTime: Int64): Boolean;
begin
  Result := (aTime <= 0) or DoAccept(FLastTime, aKey, aTime, False);
end;

function TsgcTraderBinanceRotation.Sent(const aName: string): Boolean;
var
  vIndex: Integer;
begin
  Result := TArray.BinarySearch<string>(Names, aName, vIndex);
end;

{ TsgcTraderBroker_BinanceSpot.TSink }

destructor TsgcTraderBroker_BinanceSpot.TSink.Destroy;
begin
  if FClient <> nil then
  begin
    FClient.WatchDog.Enabled := False;
    // ... a start or stop thread may still be queued or connecting
    TsgcTraderWSClient(FClient).WaitIdle(CS_SGCTRADER_BINANCE_QUIESCE_MS);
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
    FWS.OnBinanceUserStreamSubscribed := nil;
  try
    FreeAndNil(FWS);
    FreeAndNil(FClient);
  except
    // ... stopping: nothing left to report to
  end;
  inherited;
end;

function TsgcTraderBroker_BinanceSpot.TSink.DoCurrent: Boolean;
begin
  // ... an aligned Integer read is atomic
  if FPrivate then
    Result := FGeneration = FBroker.FPrivateGen[FSlot]
  else
    Result := FGeneration = FBroker.FPublicGen[FSlot];
end;

procedure TsgcTraderBroker_BinanceSpot.TSink.DoPush(const aChannel,
  aRaw: string);
begin
  if DoCurrent then
    FBroker.DoSocketPush(aChannel, aRaw, FPrivate);
end;

procedure TsgcTraderBroker_BinanceSpot.TSink.DoStart;
begin
  TsgcTraderWSClient(FClient).Request(True);
end;

procedure TsgcTraderBroker_BinanceSpot.TSink.DoStop;
begin
  TsgcTraderWSClient(FClient).Request(False);
end;

function TsgcTraderBroker_BinanceSpot.TSink.DoStopped: Boolean;
begin
  // ... Active reads the connection pointer of the client, it does not
  // ... touch the socket
  Result := (FClient = nil) or (TsgcTraderWSClient(FClient).Idle and
    not FClient.Active);
end;

procedure TsgcTraderBroker_BinanceSpot.TSink.OnConnect
  (Connection: TsgcWSConnection);
begin
  if DoCurrent then
    DoPush(FConnChannel, CS_SGCTRADER_BINANCE_CONN_UP)
  else
    // ... a start that ran after the stop of a retired client: close it
    DoStop;
end;

procedure TsgcTraderBroker_BinanceSpot.TSink.OnDisconnect
  (Connection: TsgcWSConnection; Code: Integer);
begin
  DoPush(FConnChannel, CS_SGCTRADER_BINANCE_CONN_DOWN);
end;

procedure TsgcTraderBroker_BinanceSpot.TSink.OnMessage
  (Connection: TsgcWSConnection; const Text: string);
begin
  DoPush(FDataChannel, Text);
end;

procedure TsgcTraderBroker_BinanceSpot.TSink.OnError
  (Connection: TsgcWSConnection; const Error: string);
begin
  DoPush(FConnChannel, CS_SGCTRADER_BINANCE_CONN_ERROR + Error);
end;

procedure TsgcTraderBroker_BinanceSpot.TSink.OnException
  (Connection: TsgcWSConnection; E: Exception);
begin
  // ... a failed connect arrives here (no connection, no OnError)
  // ... a graceful close of the venue is a disconnect, not an error
  DoPush(FConnChannel, sgcTraderSocketExceptionItem(E,
    CS_SGCTRADER_BINANCE_CONN_ERROR, CS_SGCTRADER_BINANCE_CONN_CLOSED));
end;

procedure TsgcTraderBroker_BinanceSpot.TSink.OnUserStreamSubscribed
  (Sender: TObject; SubscriptionId: Integer);
begin
  DoPush(FConnChannel, CS_SGCTRADER_BINANCE_CONN_READY);
end;

procedure TsgcTraderBroker_BinanceSpot.TSink.OnBeforeWatchDog(Sender: TObject;
var Handled: Boolean);
begin
  // ... the WatchDog keeps its timer and attempts; its start goes through
  // ... DoStart so the destructor knows about the thread
  Handled := True;
  if DoCurrent and not FClient.Active then
    DoStart;
end;

{ TsgcTraderBroker_BinanceSpot: connections }

function TsgcTraderBroker_BinanceSpot.DoCreateSink(aPrivate: Boolean;
aSlot: Integer): TSink;
var
  vClient: TsgcTraderBinanceSpotClient;
  vWS: TsgcTraderBinanceSpotWS;
begin
  Result := TSink.Create;
  try
    Result.FBroker := Self;
    Result.FPrivate := aPrivate;
    Result.FSlot := aSlot;
    // ... from here on the events of the earlier sinks of the side are stale
    if aPrivate then
    begin
      Result.FGeneration := TInterlocked.Increment(FPrivateGen[aSlot]);
      Result.FConnChannel := TsgcTraderBinanceRotation.SlotChannel
        (CS_SGCTRADER_BINANCE_CH_PRIVATE_CONN, aSlot);
      Result.FDataChannel := TsgcTraderBinanceRotation.SlotChannel
        (CS_SGCTRADER_BINANCE_CH_PRIVATE, aSlot);
    end
    else
    begin
      Result.FGeneration := TInterlocked.Increment(FPublicGen[aSlot]);
      Result.FConnChannel := TsgcTraderBinanceRotation.SlotChannel
        (CS_SGCTRADER_BINANCE_CH_PUBLIC_CONN, aSlot);
      Result.FDataChannel := TsgcTraderBinanceRotation.SlotChannel
        (CS_SGCTRADER_BINANCE_CH_PUBLIC, aSlot);
    end;
    vClient := TsgcTraderBinanceSpotClient.Create(nil);
    Result.FClient := vClient;
    vWS := TsgcTraderBinanceSpotWS.Create(nil);
    Result.FWS := vWS;
    vClient.NotifyEvents := neNoSync;
    vClient.TLSOptions.IOHandler := iohSChannel;
    sgcTraderSetConnectTimeouts(vClient);
    sgcTraderBinanceSetWatchDog(vClient.WatchDog);
    // ... the user data stream connection copies it when it is created
    vWS.NotifyEvents := neNoSync;
    vWS.Binance.UseCombinedStreams := True;
    vWS.Binance.Resubscribe := True;
    // ... the adapter batches and paces its frames (FPacer): the component
    // ... must not pace them again by sleeping on the engine worker
    vWS.Throttle.PaceBatch := False;
    vWS.Binance.TestNet := FTestNet;
    // ... the adapter rotates both connections itself on serverShutdown,
    // ... make before break: the component must not reconnect them at once
    vWS.Binance.ReconnectOnServerShutdown := False;
    vWS.Binance.MaxConnectionAge := 0;
    if aPrivate then
    begin
      FCredLock.Enter;
      try
        vWS.Binance.ApiKey := FApiKey;
        vWS.Binance.ApiSecret := FApiSecret;
      finally
        FCredLock.Leave;
      end;
      vWS.Binance.UserStream := True;
      vWS.OnBinanceUserStreamSubscribed := Result.OnUserStreamSubscribed;
    end
    else
      vWS.FURL := FPublicURL;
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

procedure TsgcTraderBroker_BinanceSpot.DoRetire(var aSink: TSink);
begin
  if aSink = nil then
    Exit;
  // ... every later event of it is stale
  if aSink.FPrivate then
    TInterlocked.Increment(FPrivateGen[aSink.FSlot])
  else
    TInterlocked.Increment(FPublicGen[aSink.FSlot]);
  aSink.FClient.WatchDog.Enabled := False;
  // ... returns at once, a thread of the component disconnects
  aSink.DoStop;
  FRetired.Add(aSink, aSink.DoStopped);
  aSink := nil;
end;

procedure TsgcTraderBroker_BinanceSpot.DoSocketPush(const aChannel,
  aRaw: string; aCritical: Boolean);
begin
  PushInbound(aChannel, Clock.LocalNow, aRaw, aCritical);
end;

procedure TsgcTraderBroker_BinanceSpot.DoConnectPublic;
begin
  if FPublicSink = nil then
  begin
    FPublicSink := DoCreateSink(False, FPublicRot.Slot);
    FPublicWS := FPublicSink.FWS;
    FPublicClient := FPublicSink.FClient;
  end;
  // ... returns at once: a thread of the component connects and every
  // ... outcome (up, down, error) comes back as a pubconn item
  FPublicSink.DoStart;
end;

procedure TsgcTraderBroker_BinanceSpot.DoConnectPrivate;
begin
  if FPrivateSink = nil then
  begin
    FPrivateSink := DoCreateSink(True, FPrivateRot.Slot);
    FPrivateWS := FPrivateSink.FWS;
    FPrivateClient := FPrivateSink.FClient;
  end;
  // ... returns at once, every outcome comes back as a privconn item
  FPrivateSink.DoStart;
end;

procedure TsgcTraderBroker_BinanceSpot.DoDisconnect;
var
  vKeys: TArray<string>;
  vEntry: TStreamEntry;
  i: Integer;
begin
  DoRetire(FPrivateNext);
  DoRetire(FPublicNext);
  DoRetire(FPrivateSink);
  DoRetire(FPublicSink);
  FPrivateRot.Finish(Clock.LocalNow, False);
  FPublicRot.Finish(Clock.LocalNow, False);
  FPrivateRot.ConnectedMs := 0;
  FPublicRot.ConnectedMs := 0;
  FPrivateWS := nil;
  FPrivateClient := nil;
  FPublicWS := nil;
  FPublicClient := nil;
  FPublicUp := False;
  FPrivateUp := False;
  FPacer.Clear;
  // ... a new component holds nothing: every stream is sent again
  vKeys := FStreams.Keys.ToArray;
  for i := 0 to High(vKeys) do
  begin
    vEntry := FStreams[vKeys[i]];
    vEntry.Sent := False;
    FStreams[vKeys[i]] := vEntry;
  end;
end;

procedure TsgcTraderBroker_BinanceSpot.DoSendPending;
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
    if vEntry.Sent then
      Inc(vHeld)
    else
      FPacer.Subscribe(vKeys[i]);
  end;
  // ... a reconnect: the replay frames of the component count against the
  // ... message limit of the connection
  if vHeld > 0 then
    FPacer.Charge((vHeld + CS_SGCTRADER_BINANCE_REPLAY_BATCH - 1)
      div CS_SGCTRADER_BINANCE_REPLAY_BATCH);
  // ... DoPacedSend leaves the books to the loop below
  FInSendPending := True;
  try
    FPacer.Flush;
  finally
    FInSendPending := False;
  end;
  // ... a snapshot of every book on every connect, after the SUBSCRIBE frame
  // ... just sent (or replayed by the component), so the stream is
  // ... buffering when it arrives
  for i := 0 to High(vKeys) do
  begin
    vEntry := FStreams[vKeys[i]];
    if vEntry.Stream = stBook then
      DoResyncBook(vEntry.Symbol);
  end;
end;

procedure TsgcTraderBroker_BinanceSpot.DoPacedSend(aSubscribe: Boolean;
const aNames: TArray<string>);
var
  vEntry: TStreamEntry;
  i: Integer;
begin
  // ... a name sent while there is no component is queued again by the
  // ... next up (Sent stays False)
  if FPublicWS <> nil then
    try
      if aSubscribe then
        FPublicWS.SubscribeStreams(aNames)
      else
        FPublicWS.UnsubscribeStreams(aNames);
    except
      on E: Exception do
        if aSubscribe then
          ReportMessage(bekError, '', 'Binance subscribe: ' + E.Message)
        else
          ReportMessage(bekError, '', 'Binance unsubscribe: ' + E.Message);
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
    // ... after the SUBSCRIBE frame, so the stream buffers until it arrives
    if (vEntry.Stream = stBook) and not FInSendPending then
      DoResyncBook(vEntry.Symbol);
  end;
end;

procedure TsgcTraderBroker_BinanceSpot.DoTick;
begin
  inherited;
  // ... a stopped sink is freed once its stop has completed
  FRetired.Sweep(Clock.LocalNow);
  // ... every stream queued since the last tick leaves in one paced frame
  if FPublicUp then
    FPacer.Flush;
  if (FTimeSyncDue > 0) and (Clock.LocalNow >= FTimeSyncDue) then
    DoScheduleTimeSync;
  DoTickRotation(False, Clock.LocalNow);
  DoTickRotation(True, Clock.LocalNow);
end;

function TsgcTraderBroker_BinanceSpot.SupportedOrderKinds: TsgcTraderOrderKinds;
begin
  Result := [tokMarket, tokLimit, tokLimitMaker, tokStopMarket, tokStopLimit,
    tokTakeProfitMarket, tokTakeProfitLimit];
end;

procedure TsgcTraderBroker_BinanceSpot.DoApplyAccountFees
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

procedure TsgcTraderBroker_BinanceSpot.DoApplyFillOnce
  (const aFill: TsgcTraderFill);
var
  vSum: TsgcTraderDecimal;
begin
  // ... a trade comes from the push, the new order answer or the trades of
  // ... the order: it is applied once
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

procedure TsgcTraderBroker_BinanceSpot.DoCheckFills(const aOrder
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

procedure TsgcTraderBroker_BinanceSpot.DoFetchFills(const aOrder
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
    ([DoWeight(CS_SGCTRADER_BINANCE_W_MY_TRADES_ORDER)],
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
          IntToStr(CS_SGCTRADER_BINANCE_MY_TRADES_LIMIT);
        vKey := 'GET /api/v3/myTrades?';
        if vFrom <> '' then
        begin
          vParams := vParams + '&fromId=' + vFrom;
          vKey := vKey + 'fromId=' + vFrom + '&';
        end;
        vKey := vKey + 'limit=' + IntToStr(CS_SGCTRADER_BINANCE_MY_TRADES_LIMIT)
          + '&orderId=' + vOrderId + '&symbol=' + vNative;
        vRows := sgcTraderBinanceParseMyTrades(DoFetch(aClient, vKey, 'GET',
          '/api/v3/myTrades', vParams, True, True), BrokerId, Instruments);
        vAll := vAll + vRows;
        Inc(vPages);
        vMore := Length(vRows) >= CS_SGCTRADER_BINANCE_MY_TRADES_LIMIT;
        if vMore then
        begin
          vLast := 0;
          for i := 0 to High(vRows) do
            if StrToInt64(vRows[i].TradeId) > vLast then
              vLast := StrToInt64(vRows[i].TradeId);
          vFrom := IntToStr(vLast + 1);
        end;
      until not vMore or (vPages >= CS_SGCTRADER_BINANCE_MAX_FILL_PAGES);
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

procedure TsgcTraderBroker_BinanceSpot.DoLoadFees(const aSymbol,
  aNative: string);
var
  vSymbol, vNative: string;
begin
  vSymbol := aSymbol;
  vNative := aNative;
  FFees.AddOrSetValue(vNative, nil);
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoWeight(CS_SGCTRADER_BINANCE_W_COMMISSION)], procedure(aClient: TObject)
    var
      vMaker, vTaker: TsgcTraderDecimal;
    begin
      if not sgcTraderBinanceParseCommission(DoFetch(aClient,
        'GET /api/v3/account/commission?symbol=' + vNative, 'GET',
        '/api/v3/account/commission', 'symbol=' + vNative, True, True), vNative,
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

procedure TsgcTraderBroker_BinanceSpot.DoSubscribe(const aSymbol: string;
aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vInstrument: TsgcTraderInstrument;
  vStream: TsgcTraderStream;
  vEntry: TStreamEntry;
  vName: string;
  vNames: TArray<string>;
  vKinds: TArray<TsgcTraderStream>;
  vBook: Boolean;
  i: Integer;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) or
    (vInstrument.NativeSymbol = '') then
    raise EsgcTraderBroker.Create('unknown instrument ' + aSymbol);
  // the account rates replace the default fees, once per symbol
  if HasCredentials and not FFees.ContainsKey(vInstrument.NativeSymbol) then
    DoLoadFees(aSymbol, vInstrument.NativeSymbol);
  vNames := nil;
  vKinds := nil;
  for vStream := Low(TsgcTraderStream) to High(TsgcTraderStream) do
  begin
    if not(vStream in aStreams) then
      Continue;
    vName := sgcTraderBinanceStreamName(vInstrument.NativeSymbol, vStream,
      aInterval);
    // ... held already: the component replays it after a reconnect
    if FStreams.ContainsKey(vName) then
      Continue;
    vNames := vNames + [vName];
    vKinds := vKinds + [vStream];
  end;
  if FStreams.Count + Length(vNames) > CS_SGCTRADER_BINANCE_MAX_STREAMS then
    raise EsgcTraderBroker.CreateFmt('Binance allows %d streams per connection',
      [CS_SGCTRADER_BINANCE_MAX_STREAMS]);
  vBook := False;
  for i := 0 to High(vNames) do
  begin
    vEntry.Symbol := aSymbol;
    vEntry.Stream := vKinds[i];
    // ... queued: every stream queued until the next tick leaves in one
    // ... paced frame (DoPacedSend). True when it cancelled a pending
    // ... unsubscribe, the component still holds the stream
    vEntry.Sent := FPacer.Subscribe(vNames[i]);
    FStreams.Add(vNames[i], vEntry);
    if vEntry.Sent and FPublicUp and (vKinds[i] = stBook) then
      vBook := True;
  end;
  // ... no new frame for a book still held: its new store needs a snapshot
  if vBook then
    DoResyncBook(aSymbol);
end;

procedure TsgcTraderBroker_BinanceSpot.DoUnsubscribe(const aSymbol: string;
aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vInstrument: TsgcTraderInstrument;
  vStream: TsgcTraderStream;
  vEntry: TStreamEntry;
  vName: string;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) then
    Exit;
  for vStream := Low(TsgcTraderStream) to High(TsgcTraderStream) do
  begin
    if not(vStream in aStreams) then
      Continue;
    vName := sgcTraderBinanceStreamName(vInstrument.NativeSymbol, vStream,
      aInterval);
    if not FStreams.TryGetValue(vName, vEntry) then
      Continue;
    FStreams.Remove(vName);
    // ... paced like the subscribes; a stream never sent leaves the queue
    FPacer.Unsubscribe(vName, vEntry.Sent);
  end;
end;

function TsgcTraderBroker_BinanceSpot.DoSequencePolicy(const aSymbol: string)
  : TsgcTraderBookSeqPolicy;
begin
  Result := bspBinanceSpot;
end;

function TsgcTraderBroker_BinanceSpot.DoMarketOf(const aRoute
  : TsgcTraderBinanceRoute; out aMarket: TsgcTraderBinanceMarket): Boolean;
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
    tmkSpot, aRoute.Symbol, vInstrument) and aMarket.Init(vInstrument);
  if Result then
    FMarkets.Add(aMarket);
end;

procedure TsgcTraderBroker_BinanceSpot.DoHandlePublic(const aRaw: string);
var
  vRoute: TsgcTraderBinanceRoute;
  vMarket: TsgcTraderBinanceMarket;
  vInfo: TsgcTraderBookSeqInfo;
  vTrade: TsgcTraderBinanceTrade;
  vKline: TsgcTraderBinanceKline;
  vTicker: TsgcTraderTicker;
begin
  if not sgcTraderBinanceRoute(aRaw, vRoute) then
    Exit;
  if vRoute.EventTime > 0 then
    NotifyPublicMessage(vRoute.EventTime);
  case vRoute.event of
    bevDepthUpdate:
      if DoMarketOf(vRoute, vMarket) and sgcTraderBinanceParseDepthUpdate(aRaw,
        vMarket, FDepth) then
      begin
        vInfo := Default (TsgcTraderBookSeqInfo);
        vInfo.FirstId := FDepth.FirstUpdateId;
        vInfo.LastId := FDepth.FinalUpdateId;
        vInfo.EventTime := FDepth.EventTime;
        if not FPublicRot.Filtering or FPublicRot.AcceptDepth(vMarket.Symbol,
          vInfo.LastId) then
          ApplyBookDelta(vMarket.Symbol,
            Slice(PsgcTraderBinanceLevels(FDepth.Bids)^, FDepth.BidCount),
            Slice(PsgcTraderBinanceLevels(FDepth.Asks)^,
            FDepth.AskCount), vInfo);
      end;
    bevTrade, bevAggTrade:
      if DoMarketOf(vRoute, vMarket) and sgcTraderBinanceParseTrade(aRaw,
        vMarket, vTrade) and (not FPublicRot.Filtering or
        FPublicRot.AcceptTrade(vMarket.Symbol + IntToStr(Ord(vRoute.event)),
        vTrade.TradeId)) then
        ApplyTrade(sgcTraderBinanceToTrade(vMarket, vTrade));
    bevKline:
      if DoMarketOf(vRoute, vMarket) and sgcTraderBinanceParseKline(aRaw,
        vMarket, vKline) and (not FPublicRot.Filtering or
        FPublicRot.AcceptTime('k' + vMarket.Symbol +
        IntToStr(Ord(vKline.Interval)), vRoute.EventTime)) then
        ApplyCandle(vMarket.Symbol, vKline.Interval, vKline.Candle);
    bevTicker24h:
      begin
        vTicker := Default (TsgcTraderTicker);
        if DoMarketOf(vRoute, vMarket) and sgcTraderBinanceParseTicker(aRaw,
          vMarket, vTicker) and
          (not FPublicRot.Filtering or FPublicRot.AcceptTime('t' +
          vMarket.Symbol, vRoute.EventTime)) then
          ApplyTicker(vTicker);
      end;
    bevServerShutdown:
      begin
        ReportMessage(bekInfo, '',
          'Binance market connection: server shutdown');
        // ... a planned close: make before break
        DoStartRotation(False, 'server shutdown');
      end;
    bevError:
      ReportMessage(bekError, '', 'Binance market streams: ' + aRaw);
  end;
  // ... the old stream may have caught up with the new one
  if FPublicRot.Active and (FPublicRot.DeliveredMs > 0) then
    DoTrySwitch(False);
end;

procedure TsgcTraderBroker_BinanceSpot.DoApplyBalanceDelta
  (const aDelta: TsgcTraderBinanceBalanceDelta);
var
  vBalance: TsgcTraderBalance;
  vList: TArray<TsgcTraderBalance>;
  i: Integer;
begin
  vBalance.Asset := aDelta.Asset;
  vBalance.Free := TsgcTraderDecimal.Zero;
  vBalance.Locked := TsgcTraderDecimal.Zero;
  vList := Balances;
  for i := 0 to High(vList) do
  begin
    if vList[i].Asset = aDelta.Asset then
    begin
      vBalance := vList[i];
      Break;
    end;
  end;
  vBalance.Free := vBalance.Free + aDelta.Delta;
  ApplyBalance(vBalance);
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

function TsgcTraderBroker_BinanceSpot.DoDropPrivate: Boolean;
begin
  // ... only a connected private side outside a rotation
  Result := FPrivateUp and not FPrivateRot.Active;
  if not Result then
    Exit;
  if Offline then
  begin
    // ... no socket: the down item its OnDisconnect pushes
    DoSocketPush(TsgcTraderBinanceRotation.SlotChannel
      (CS_SGCTRADER_BINANCE_CH_PRIVATE_CONN, FPrivateRot.Slot),
      CS_SGCTRADER_BINANCE_CONN_DOWN, True);
    Exit;
  end;
  Result := (FPrivateSink <> nil) and (FPrivateSink.FClient <> nil);
  if Result then
    Result := DoDropConnection(FPrivateSink.FClient);
end;

procedure TsgcTraderBroker_BinanceSpot.DoPrivateDown(const aReason: string);
begin
  if FPrivateUp then
  begin
    FPrivateUp := False;
    NotifyPrivateDisconnected;
  end;
  ReportMessage(bekInfo, '', 'Binance user data stream: ' + aReason);
end;

procedure TsgcTraderBroker_BinanceSpot.DoHandlePrivate(const aRaw: string);
var
  vRoute: TsgcTraderBinanceRoute;
  vMarket: TsgcTraderBinanceMarket;
  vReport: TsgcTraderBinanceExecution;
  vPosition: TsgcTraderBinanceAccountPosition;
  vDelta: TsgcTraderBinanceBalanceDelta;
  i: Integer;
begin
  if not sgcTraderBinanceRoute(aRaw, vRoute) then
  begin
    // ... an error answer of the user data stream request
    if not DoCheckAuth(aRaw) then
      ReportMessage(bekError, '', 'Binance user data: malformed message');
    Exit;
  end;
  // ... around a switch the old and the new user data stream deliver the
  // ... same events: each counts once (keyed by its text from the "event"
  // ... member on, a subscription id ahead of it differs per connection)
  if FPrivateRot.Filtering and
    (vRoute.event in [bevExecutionReport, bevAccountPosition, bevBalanceUpdate])
  then
  begin
    i := Pos('"event":', aRaw);
    if i < 1 then
      i := 1;
    if not FPrivateRot.AcceptTrade(Copy(aRaw, i, MaxInt), 0) then
      Exit;
  end;
  case vRoute.event of
    bevExecutionReport:
      if DoMarketOf(vRoute, vMarket) and sgcTraderBinanceParseExecutionReport
        (aRaw, vMarket, vReport) then
      begin
        ApplyOrderUpdate(vReport.order);
        if vReport.HasFill then
          DoApplyFillOnce(vReport.fill);
      end
      else
        ReportMessage(bekError, vRoute.Symbol,
          'Binance user data: executionReport not parsed');
    bevAccountPosition:
      if sgcTraderBinanceParseAccountPosition(aRaw, vPosition) then
        for i := 0 to High(vPosition.Balances) do
          ApplyBalance(vPosition.Balances[i]);
    bevBalanceUpdate:
      if sgcTraderBinanceParseBalanceUpdate(aRaw, vDelta) then
        DoApplyBalanceDelta(vDelta);
    bevStreamTerminated:
      DoPrivateDown('terminated, subscribing again');
    bevServerShutdown:
      begin
        // ... make before break, the same path as the 24 h limit
        DoStartRotation(True, 'server shutdown');
        if not FPrivateRot.Active then
          ReportMessage(bekInfo, '', 'Binance user data stream: server ' +
            'shutdown, reconnecting when the venue closes the connection');
      end;
    bevError:
      if not DoCheckAuth(aRaw) then
        ReportMessage(bekError, '', 'Binance user data: ' + aRaw);
  end;
end;

procedure TsgcTraderBroker_BinanceSpot.DoHandlePublicConn(const aRaw: string);
begin
  if aRaw = CS_SGCTRADER_BINANCE_CONN_UP then
  begin
    if FPublicRot.Active and FPublicRot.OldDown then
    begin
      // ... the old connection is back: it replaces the new one
      FPublicRot.OldDown := False;
      DoAbandon(False, 'the old connection is back');
    end;
    FPublicRot.ConnectedMs := Clock.LocalNow;
    FPublicUp := True;
    // ... a reconnect: the local clock may have moved while it was down
    if FPublicSeen then
      DoScheduleTimeSync;
    FPublicSeen := True;
    NotifyPublicConnected;
    DoSendPending;
  end
  else if aRaw = CS_SGCTRADER_BINANCE_CONN_DOWN then
  begin
    FPublicUp := False;
    if FPublicRot.Active then
    begin
      // ... a planned close: the books stay, the new connection takes over
      FPublicRot.OldDown := True;
      ReportMessage(bekInfo, '',
        'Binance market streams: the old connection closed, the new one takes over');
      DoTrySwitch(False);
    end
    else
    begin
      FPublicRot.ConnectedMs := 0;
      NotifyPublicDisconnected;
    end;
  end
  else if StartsStr(CS_SGCTRADER_BINANCE_CONN_CLOSED, aRaw) then
    sgcTraderLog.Info('Binance', 'the venue closed the connection, ' +
      Copy(aRaw, Length(CS_SGCTRADER_BINANCE_CONN_CLOSED) + 1, MaxInt))
  else if StartsStr(CS_SGCTRADER_BINANCE_CONN_ERROR, aRaw) then
    ReportMessage(bekError, '', 'Binance market streams: ' + Copy(aRaw,
      Length(CS_SGCTRADER_BINANCE_CONN_ERROR) + 1, MaxInt));
end;

procedure TsgcTraderBroker_BinanceSpot.DoHandlePrivateConn(const aRaw: string);
var
  vText: string;
begin
  if (aRaw = CS_SGCTRADER_BINANCE_CONN_UP) or
    (aRaw = CS_SGCTRADER_BINANCE_CONN_READY) then
  begin
    if FPrivateRot.Active and FPrivateRot.OldDown then
    begin
      FPrivateRot.OldDown := False;
      DoAbandon(True, 'the old connection is back');
    end;
    FPrivateRot.ConnectedMs := Clock.LocalNow;
    if not FPrivateUp then
    begin
      FPrivateUp := True;
      NotifyPrivateConnected;
    end;
    if aRaw = CS_SGCTRADER_BINANCE_CONN_READY then
    begin
      NotifyAuthenticated;
      NotifyPrivateReady;
    end;
  end
  else if aRaw = CS_SGCTRADER_BINANCE_CONN_DOWN then
  begin
    if FPrivateRot.Active then
      FPrivateRot.OldDown := True
    else
      FPrivateRot.ConnectedMs := 0;
    DoPrivateDown('disconnected');
  end
  else if StartsStr(CS_SGCTRADER_BINANCE_CONN_CLOSED, aRaw) then
    sgcTraderLog.Info('Binance', 'the venue closed the connection, ' +
      Copy(aRaw, Length(CS_SGCTRADER_BINANCE_CONN_CLOSED) + 1, MaxInt))
  else if StartsStr(CS_SGCTRADER_BINANCE_CONN_ERROR, aRaw) then
  begin
    vText := Copy(aRaw, Length(CS_SGCTRADER_BINANCE_CONN_ERROR) + 1, MaxInt);
    if not DoCheckAuth(vText) then
      ReportMessage(bekError, '', 'Binance user data stream: ' + vText);
  end;
end;

const
  CS_SIDE_NAME: array [Boolean] of string = ('Binance market streams',
    'Binance user data stream');

function TsgcTraderBroker_BinanceSpot.DoCheckAuth(const aText: string): Boolean;
var
  vReason: string;
begin
  Result := sgcTraderBinanceAuthError(aText, vReason);
  if not Result then
    Exit;
  // ... a definite answer: the same key cannot succeed, so no retry
  if FPrivateSink <> nil then
  begin
    FPrivateSink.FClient.WatchDog.Enabled := False;
    FPrivateSink.DoStop;
  end;
  FPrivateUp := False;
  ReportMessage(bekError, '', 'Binance user data stream: ' + vReason);
  NotifyAuthFailed(vReason);
end;

function TsgcTraderBroker_BinanceSpot.DoRot(aPrivate: Boolean)
  : TsgcTraderBinanceRotation;
begin
  if aPrivate then
    Result := FPrivateRot
  else
    Result := FPublicRot;
end;

procedure TsgcTraderBroker_BinanceSpot.DoStartRotation(aPrivate: Boolean;
const aReason: string);
var
  vRot: TsgcTraderBinanceRotation;
  vSink, vNext: TSink;
  vUp: Boolean;
begin
  vRot := DoRot(aPrivate);
  if aPrivate then
  begin
    vSink := FPrivateSink;
    vUp := FPrivateUp;
  end
  else
  begin
    vSink := FPublicSink;
    vUp := FPublicUp;
  end;
  // ... nothing to keep while it is down: the reconnect handles it
  if vRot.Active or not vUp then
    Exit;
  vRot.Start(Clock.LocalNow, aReason);
  ReportMessage(bekInfo, '', CS_SIDE_NAME[aPrivate] +
    ': rotating the connection (' + aReason + ')');
  // ... the old connection must not reconnect by itself meanwhile
  if vSink <> nil then
    vSink.FClient.WatchDog.Enabled := False;
  if Offline then
    Exit;
  vNext := DoCreateSink(aPrivate, 1 - vRot.Slot);
  if aPrivate then
    FPrivateNext := vNext
  else
    FPublicNext := vNext;
  vNext.DoStart;
end;

procedure TsgcTraderBroker_BinanceSpot.DoSubscribeNext;
var
  vKeys: TArray<string>;
  vNames: TList<string>;
  i: Integer;
begin
  vKeys := FStreams.Keys.ToArray;
  TArray.Sort<string>(vKeys);
  vNames := TList<string>.Create;
  try
    for i := 0 to High(vKeys) do
      if FStreams[vKeys[i]].Sent then
        vNames.Add(vKeys[i]);
    FPublicRot.Names := vNames.ToArray;
  finally
    vNames.Free;
  end;
  // ... nothing to wait for
  if Length(FPublicRot.Names) = 0 then
  begin
    DoSwitch(False);
    Exit;
  end;
  if FPublicNext = nil then
    Exit;
  try
    i := 0;
    while i < Length(FPublicRot.Names) do
    begin
      FPublicNext.FWS.SubscribeStreams(Copy(FPublicRot.Names, i,
        CS_SGCTRADER_BINANCE_REPLAY_BATCH));
      Inc(i, CS_SGCTRADER_BINANCE_REPLAY_BATCH);
    end;
  except
    on E: Exception do
      ReportMessage(bekError, '', 'Binance market streams, new connection: ' +
        E.Message);
  end;
end;

procedure TsgcTraderBroker_BinanceSpot.DoHandleNext(aPrivate, aConn: Boolean;
const aRaw: string);
var
  vRot: TsgcTraderBinanceRotation;
  vRoute: TsgcTraderBinanceRoute;
  vMarket: TsgcTraderBinanceMarket;
begin
  vRot := DoRot(aPrivate);
  if aConn then
  begin
    if aRaw = CS_SGCTRADER_BINANCE_CONN_UP then
    begin
      vRot.NextUpMs := Clock.LocalNow;
      if not aPrivate then
        DoSubscribeNext;
    end
    else if aRaw = CS_SGCTRADER_BINANCE_CONN_READY then
    begin
      // ... the user data stream of the new connection is subscribed
      if vRot.NextUpMs = 0 then
        vRot.NextUpMs := Clock.LocalNow;
      if aPrivate then
        DoSwitch(True);
    end
    else if aRaw = CS_SGCTRADER_BINANCE_CONN_DOWN then
      DoAbandon(aPrivate, 'the new connection closed')
    else if StartsStr(CS_SGCTRADER_BINANCE_CONN_CLOSED, aRaw) then
      sgcTraderLog.Info('Binance', 'the venue closed the connection, ' +
        Copy(aRaw, Length(CS_SGCTRADER_BINANCE_CONN_CLOSED) + 1, MaxInt))
    else if StartsStr(CS_SGCTRADER_BINANCE_CONN_ERROR, aRaw) then
      ReportMessage(bekError, '', CS_SIDE_NAME[aPrivate] + ', new connection: '
        + Copy(aRaw, Length(CS_SGCTRADER_BINANCE_CONN_ERROR) + 1, MaxInt));
  end
  else if not sgcTraderBinanceRoute(aRaw, vRoute) or (vRoute.EventTime <= 0)
  then
    // ... an answer, not an event
    Exit
  else if aPrivate then
  begin
    // ... an event of the new user data stream: it takes over
    if vRot.NextUpMs = 0 then
      vRot.NextUpMs := Clock.LocalNow;
    DoSwitch(True);
    DoHandlePrivate(aRaw);
  end
  else
  begin
    vRot.Hold(aRaw);
    if (vRoute.event = bevDepthUpdate) and DoMarketOf(vRoute, vMarket) and
      sgcTraderBinanceParseDepthUpdate(aRaw, vMarket, FDepth) then
      vRot.NoteFirstDepth(vMarket.Symbol, FDepth.FirstUpdateId - 1);
    if vRot.DeliveredMs = 0 then
      vRot.DeliveredMs := Clock.LocalNow;
    DoTrySwitch(False);
  end;
end;

procedure TsgcTraderBroker_BinanceSpot.DoTrySwitch(aPrivate: Boolean);
var
  vRot: TsgcTraderBinanceRotation;
begin
  vRot := DoRot(aPrivate);
  if not vRot.Active or (vRot.NextUpMs = 0) or (vRot.DeliveredMs = 0) then
    Exit;
  // ... the old stream keeps the books until it caught up with the new one;
  // ... a book the new one does not chain resyncs by its own sequence rule
  if not vRot.OldDown and not vRot.CaughtUp and
    (Clock.LocalNow - vRot.DeliveredMs < CS_SGCTRADER_BINANCE_ROTATE_CATCHUP_MS)
  then
    Exit;
  DoSwitch(aPrivate);
end;

procedure TsgcTraderBroker_BinanceSpot.DoSwitch(aPrivate: Boolean);
var
  vRot: TsgcTraderBinanceRotation;
  vOld: TSink;
  vHeld, vKeys: TArray<string>;
  vEntry: TStreamEntry;
  vWasUp: Boolean;
  i: Integer;
begin
  vRot := DoRot(aPrivate);
  if aPrivate then
  begin
    vOld := FPrivateSink;
    FPrivateSink := FPrivateNext;
    FPrivateNext := nil;
    if FPrivateSink <> nil then
    begin
      FPrivateWS := FPrivateSink.FWS;
      FPrivateClient := FPrivateSink.FClient;
    end;
    vWasUp := FPrivateUp;
    FPrivateUp := True;
  end
  else
  begin
    vOld := FPublicSink;
    FPublicSink := FPublicNext;
    FPublicNext := nil;
    if FPublicSink <> nil then
    begin
      FPublicWS := FPublicSink.FWS;
      FPublicClient := FPublicSink.FClient;
    end;
    vWasUp := FPublicUp;
    FPublicUp := True;
  end;
  // ... every later item of the old slot is stale
  if vOld <> nil then
    DoRetire(vOld)
  else if aPrivate then
    TInterlocked.Increment(FPrivateGen[vRot.Slot])
  else
    TInterlocked.Increment(FPublicGen[vRot.Slot]);
  vHeld := vRot.TakeHeld;
  vRot.Finish(Clock.LocalNow, True);
  ReportMessage(bekInfo, '', CS_SIDE_NAME[aPrivate] +
    ': switched to the new connection');
  if aPrivate then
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
    if vEntry.Sent and not vRot.Sent(vKeys[i]) then
    begin
      vEntry.Sent := False;
      FStreams[vKeys[i]] := vEntry;
      FPacer.Subscribe(vKeys[i]);
    end;
  end;
  for i := 0 to High(vHeld) do
    DoHandlePublic(vHeld[i]);
end;

procedure TsgcTraderBroker_BinanceSpot.DoAbandon(aPrivate: Boolean;
const aReason: string);
var
  vRot: TsgcTraderBinanceRotation;
  vSink: TSink;
  vNow: Int64;
begin
  vRot := DoRot(aPrivate);
  if not vRot.Active then
    Exit;
  if aPrivate then
  begin
    DoRetire(FPrivateNext);
    vSink := FPrivateSink;
  end
  else
  begin
    DoRetire(FPublicNext);
    vSink := FPublicSink;
  end;
  vNow := Clock.LocalNow;
  vRot.Finish(vNow, False);
  ReportMessage(bekInfo, '', CS_SIDE_NAME[aPrivate] + ': rotation abandoned, '
    + aReason);
  // ... the WatchDog of the old connection reconnects it when it is down
  if vSink <> nil then
    vSink.FClient.WatchDog.Enabled := True;
  if vRot.OldDown then
  begin
    // ... an unplanned drop after all
    vRot.ConnectedMs := 0;
    if not aPrivate then
      NotifyPublicDisconnected;
  end
  else
    vRot.ConnectedMs := vNow - CS_SGCTRADER_BINANCE_ROTATE_AFTER_MS +
      CS_SGCTRADER_BINANCE_ROTATE_RETRY_MS;
end;

procedure TsgcTraderBroker_BinanceSpot.DoTickRotation(aPrivate: Boolean;
aNowMs: Int64);
var
  vRot: TsgcTraderBinanceRotation;
  vUp: Boolean;
begin
  vRot := DoRot(aPrivate);
  vRot.Expire(aNowMs);
  if aPrivate then
    vUp := FPrivateUp
  else
    vUp := FPublicUp;
  if vRot.Active then
  begin
    DoTrySwitch(aPrivate);
    if vRot.Active and
      (aNowMs - vRot.StartMs >= CS_SGCTRADER_BINANCE_ROTATE_TIMEOUT_MS) then
      DoAbandon(aPrivate, 'the new connection did not deliver in time');
  end
  else if vUp and (vRot.ConnectedMs > 0) and
    (aNowMs - vRot.ConnectedMs >= CS_SGCTRADER_BINANCE_ROTATE_AFTER_MS) then
    DoStartRotation(aPrivate, '24 h limit');
end;

procedure TsgcTraderBroker_BinanceSpot.DoHandleMessage(const aChannel,
  aRaw: string; aRecvMs: Int64);
var
  vBase: string;
  vSlot: Integer;
  vPrivate, vConn: Boolean;
  vRot: TsgcTraderBinanceRotation;
begin
  vSlot := TsgcTraderBinanceRotation.SplitChannel(aChannel, vBase);
  if vBase = CS_SGCTRADER_BINANCE_CH_PUBLIC then
  begin
    vPrivate := False;
    vConn := False;
  end
  else if vBase = CS_SGCTRADER_BINANCE_CH_PRIVATE then
  begin
    vPrivate := True;
    vConn := False;
  end
  else if vBase = CS_SGCTRADER_BINANCE_CH_PUBLIC_CONN then
  begin
    vPrivate := False;
    vConn := True;
  end
  else if vBase = CS_SGCTRADER_BINANCE_CH_PRIVATE_CONN then
  begin
    vPrivate := True;
    vConn := True;
  end
  else
    Exit;
  vRot := DoRot(vPrivate);
  if vSlot <> vRot.Slot then
  begin
    // ... the new connection of a rotation, otherwise a retired one
    if vRot.Active then
      DoHandleNext(vPrivate, vConn, aRaw);
    Exit;
  end;
  if vConn then
  begin
    if vPrivate then
      DoHandlePrivateConn(aRaw)
    else
      DoHandlePublicConn(aRaw);
  end
  else if vPrivate then
    DoHandlePrivate(aRaw)
  else
    DoHandlePublic(aRaw);
end;

function TsgcTraderBroker_BinanceSpot.DoCreateRestClient: TObject;
var
  vClient: TsgcTraderBinanceSpotRestClient;
begin
  vClient := TsgcTraderBinanceSpotRestClient.Create(nil);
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
  except
    vClient.Free;
    raise;
  end;
  Result := vClient;
end;

procedure TsgcTraderBroker_BinanceSpot.DoLoadInstruments;
begin
  // ... Start: the server time first, with or without keys
  FPublicSeen := False;
  DoScheduleTimeSync;
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoWeight(CS_SGCTRADER_BINANCE_W_EXCHANGE_INFO)],
    procedure(aClient: TObject)
    var
      vInfo: TArray<TsgcTraderBinanceSymbolInfo>;
      vList: TArray<TsgcTraderInstrument>;
      i: Integer;
    begin
      vInfo := sgcTraderBinanceParseExchangeInfo(DoFetch(aClient,
        'GET /api/v3/exchangeInfo', 'GET', '/api/v3/exchangeInfo', '', False,
        False), BrokerId);
      SetLength(vList, Length(vInfo));
      for i := 0 to High(vInfo) do
        vList[i] := vInfo[i].instrument;
      PostCommand(procedure
        begin
          FMarkets.Clear;
          DoApplyAccountFees(vList);
          ApplyInstruments(vList);
        end);
    end, DoRestError('Load instruments', '')));
end;

procedure TsgcTraderBroker_BinanceSpot.DoResyncBook(const aSymbol: string);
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
    IntToStr(CS_SGCTRADER_BINANCE_DEPTH_LIMIT);
  vKey := 'GET /api/v3/depth?limit=' +
    IntToStr(CS_SGCTRADER_BINANCE_DEPTH_LIMIT) + '&symbol=' +
    vInstrument.NativeSymbol;
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoWeight(CS_SGCTRADER_BINANCE_W_DEPTH_1000)], procedure(aClient: TObject)
    var
      vSeq: Int64;
      vBids, vAsks: TArray<TsgcTraderBookLevel>;
    begin
      sgcTraderBinanceParseDepth(DoFetch(aClient, vKey, 'GET', '/api/v3/depth',
        vParams, False, False), vMarket, vSeq, vBids, vAsks);
      PostCommand(procedure
        begin
          ApplyBookSnapshot(vSymbol, vBids, vAsks, vSeq);
        end);
    end, DoRestError('Book snapshot', aSymbol)));
end;

procedure TsgcTraderBroker_BinanceSpot.DoRequestCandles(const aSymbol: string;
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

procedure TsgcTraderBroker_BinanceSpot.DoCandlePage(const aSymbol,
  aNative: string; aInterval: TsgcTraderInterval; aEndTime: Int64;
aRemaining: Integer);
var
  vSymbol, vNative, vKey, vParams, vEnd: string;
  vLimit: Integer;
begin
  vSymbol := aSymbol;
  vNative := aNative;
  vLimit := aRemaining;
  if vLimit > CS_SGCTRADER_BINANCE_KLINES_LIMIT then
    vLimit := CS_SGCTRADER_BINANCE_KLINES_LIMIT;
  vEnd := '';
  if aEndTime > 0 then
    vEnd := 'endTime=' + IntToStr(aEndTime) + '&';
  vKey := 'GET /api/v3/klines?' + vEnd + 'interval=' +
    sgcTraderBinanceIntervalName(aInterval) + '&limit=' + IntToStr(vLimit) +
    '&symbol=' + vNative;
  vParams := 'symbol=' + vNative + '&interval=' + sgcTraderBinanceIntervalName
    (aInterval) + '&limit=' + IntToStr(vLimit);
  if aEndTime > 0 then
    vParams := vParams + '&endTime=' + IntToStr(aEndTime);
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight(CS_SGCTRADER_BINANCE_W_KLINES)
    ], procedure(aClient: TObject)
    var
      vCandles: TArray<TsgcTraderCandle>;
    begin
      vCandles := sgcTraderBinanceParseKlines(DoFetch(aClient, vKey, 'GET',
        '/api/v3/klines', vParams, False, False), Clock.ServerNow);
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

procedure TsgcTraderBroker_BinanceSpot.DoReconcile(aGeneration: Integer);
begin
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight(CS_SGCTRADER_BINANCE_W_ACCOUNT
    + CS_SGCTRADER_BINANCE_W_OPEN_ORDERS_ALL)], procedure(aClient: TObject)
    var
      vBalances: TArray<TsgcTraderBalance>;
      vOpen: TArray<TsgcTraderOrder>;
      vUnknown: TsgcTraderBinanceUnknownSet;
    begin
      vBalances := sgcTraderBinanceParseAccount(DoFetch(aClient,
        'GET /api/v3/account', 'GET', '/api/v3/account', '', True, True));
      vUnknown := [];
      vOpen := sgcTraderBinanceParseOpenOrders(DoFetch(aClient,
        'GET /api/v3/openOrders', 'GET', '/api/v3/openOrders', '', True, True),
        BrokerId, Instruments, vUnknown);
      PostCommand(procedure
        var
          k: Integer;
        begin
          CompleteReconcile(aGeneration, True, vOpen, [], vBalances);
          // ... fills made while the user data stream was down
          for k := 0 to High(vOpen) do
            DoCheckFills(vOpen[k]);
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

procedure TsgcTraderBroker_BinanceSpot.DoSendOrder(const aOrder
  : TsgcTraderOrder);
var
  vInstrument: TsgcTraderInstrument;
  vId, vSymbol, vKey, vParams: string;
begin
  if not Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aOrder.Symbol);
  // ... raises for an order the venue cannot place: the base rejects it
  vParams := sgcTraderBinanceSpotOrderParams(aOrder, vInstrument);
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  vKey := 'POST /api/v3/order?newClientOrderId=' + vId + '&symbol=' +
    vInstrument.NativeSymbol;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight(CS_SGCTRADER_BINANCE_W_ORDER),
    TsgcTraderRateCost.Create(CS_SGCTRADER_BINANCE_BUCKET_ORDERS_10S, 1),
    TsgcTraderRateCost.Create(CS_SGCTRADER_BINANCE_BUCKET_ORDERS_1D, 1)],
    procedure(aClient: TObject)
    var
      vOrder: TsgcTraderOrder;
      vFills: TArray<TsgcTraderFill>;
      vUnknown: TsgcTraderBinanceUnknownSet;
      vTime: Int64;
    begin
      vUnknown := [];
      vOrder := sgcTraderBinanceParseOrder(DoFetch(aClient, vKey, 'POST',
        '/api/v3/order', vParams, True, False), BrokerId, Instruments, vFills,
        vUnknown);
      vTime := vOrder.UpdateTime;
      if vTime = 0 then
        vTime := vOrder.CreateTime;
      PostCommand(procedure
        var
          i: Integer;
        begin
          ApplyOrderAck(vId, vOrder.ExchangeOrderId, vTime);
          if vOrder.Status <> tosNew then
            ApplyOrderUpdate(vOrder);
          for i := 0 to High(vFills) do
            DoApplyFillOnce(vFills[i]);
        end);
    end, procedure(E: Exception)
    begin
      DoOrderError(vId, vSymbol, E);
    end));
end;

procedure TsgcTraderBroker_BinanceSpot.DoSendCancel(const aOrder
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
  vKey := 'DELETE /api/v3/order?origClientOrderId=' + vId + '&symbol=' +
    vInstrument.NativeSymbol;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight(CS_SGCTRADER_BINANCE_W_CANCEL)
    ], procedure(aClient: TObject)
    var
      vOrder: TsgcTraderOrder;
      vFills: TArray<TsgcTraderFill>;
      vUnknown: TsgcTraderBinanceUnknownSet;
    begin
      vUnknown := [];
      vOrder := sgcTraderBinanceParseOrder(DoFetch(aClient, vKey, 'DELETE',
        '/api/v3/order', vParams, True, False), BrokerId, Instruments, vFills,
        vUnknown);
      PostCommand(procedure
        begin
          ApplyOrderUpdate(vOrder);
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
      if (E is EsgcTraderBrokerHttp) and sgcTraderBinanceParseError
        (EsgcTraderBrokerHttp(E).Body, vError) and
        (vError.Reason = berUnknownOrder) then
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

function TsgcTraderBroker_BinanceSpot.DoSendCancelAll(const aSymbol: string;
const aOrders: TArray<TsgcTraderOrder>): Boolean;
var
  vGroups: TObjectDictionary<string, TList<string>>;
  vIds: TList<string>;
  vSymbol: string;
  i: Integer;
begin
  // one DELETE /api/v3/openOrders per symbol; the base moves aOrders to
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

procedure TsgcTraderBroker_BinanceSpot.DoCancelAllVenueSend(const aGroupSymbol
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
  vKey := 'DELETE /api/v3/openOrders?symbol=' + vInstrument.NativeSymbol;
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoWeight(CS_SGCTRADER_BINANCE_W_CANCEL_ALL)], procedure(aClient: TObject)
    var
      vCanceled: TArray<TsgcTraderOrder>;
      vUnknown: TsgcTraderBinanceUnknownSet;
    begin
      vUnknown := [];
      vCanceled := sgcTraderBinanceParseOpenOrders(DoFetch(aClient, vKey,
        'DELETE', '/api/v3/openOrders', vParams, True, False), BrokerId,
        Instruments, vUnknown);
      PostCommand(procedure
        var
          j: Integer;
        begin
          for j := 0 to High(vCanceled) do
            ApplyOrderUpdate(vCanceled[j]);
        end);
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

procedure TsgcTraderBroker_BinanceSpot.DoQueryOrder(const aOrder
  : TsgcTraderOrder);
begin
  DoQueryByClientId(aOrder, False);
end;

procedure TsgcTraderBroker_BinanceSpot.DoCancelUnknown(const aClientOrderId,
  aReason: string);
var
  vOrder: TsgcTraderOrder;
  vText: string;
begin
  // Binance does not know the order as open: it was filled, canceled or
  // expired before the cancel arrived. Spot has no reduce only orders, so
  // the cancel is the user's: a warning, not an error. The order is
  // reconciled by client order id, the cancel is never resent.
  if not Orders.TryGetByClientId(aClientOrderId, vOrder) then
    Exit;
  vText := 'Cancel ' + aClientOrderId + ' rejected: ' + aReason;
  sgcTraderLog.Warn('Binance', vText);
  ReportMessage(bekInfo, vOrder.Symbol, vText);
  // back to the open status without a message, the query sets the final one
  ApplyCancelReject(aClientOrderId, '');
  DoQueryByClientId(vOrder, True);
end;

procedure TsgcTraderBroker_BinanceSpot.DoCancelNotFound(const aClientOrderId,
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

procedure TsgcTraderBroker_BinanceSpot.DoQueryByClientId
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
  vKey := 'GET /api/v3/order?origClientOrderId=' + vId + '&symbol=' +
    vInstrument.NativeSymbol;
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoWeight(CS_SGCTRADER_BINANCE_W_QUERY_ORDER)], procedure(aClient: TObject)
    var
      vOrder: TsgcTraderOrder;
      vFills: TArray<TsgcTraderFill>;
      vUnknown: TsgcTraderBinanceUnknownSet;
    begin
      vUnknown := [];
      vOrder := sgcTraderBinanceParseOrder(DoFetch(aClient, vKey, 'GET',
        '/api/v3/order', vParams, True, True), BrokerId, Instruments, vFills,
        vUnknown);
      PostCommand(procedure
        begin
          ApplyOrderUpdate(vOrder);
          // ... fills the order made while the user data stream was down
          DoCheckFills(vOrder);
          if vAfter and (vOrder.Status in [tosFilled, tosCanceled, tosRejected,
            tosExpired]) then
            ReportMessage(bekInfo, vSymbol, 'cancel: ' + vId +
              ' already final (' + sgcTraderEnumToStr(vOrder.Status) + ')');
        end);
    end, procedure(E: Exception)
    var
      vError: TsgcTraderBinanceError;
      vReason: string;
    begin
      DoPenalize(E);
      vReason := DoErrorText(E);
      if (E is EsgcTraderBrokerHttp) and sgcTraderBinanceParseError
        (EsgcTraderBrokerHttp(E).Body, vError) and
        (vError.Reason = berUnknownOrder) then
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

function TsgcTraderBroker_BinanceSpot.DoDropPublic: Boolean;
begin
  Result := True;
  // ... a replay has no socket: the down item its OnDisconnect pushes
  if Offline then
  begin
    DoSocketPush(TsgcTraderBinanceRotation.SlotChannel
      (CS_SGCTRADER_BINANCE_CH_PUBLIC_CONN, FPublicRot.Slot),
      CS_SGCTRADER_BINANCE_CONN_DOWN, False);
    Exit;
  end;
  // ... the socket closes under the client and its WatchDog reconnects;
  // ... a connection already down is reconnecting
  if (FPublicSink <> nil) and (FPublicSink.FClient <> nil) then
    DoDropConnection(FPublicSink.FClient);
end;

end.
