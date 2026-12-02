{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Broker_OKX;

{$I sgcVer.inc}
{ OKX v5 adapter (TsgcTraderBroker_OKX, broker id okx). One adapter covers
  SPOT and SWAP, because the OKX unified account trades both on the same
  keys and connections. Phase 6.3b is the market data half, which needs no
  keys; phase 6.3d the private half (see Private below).
  Venue reference: https://www.okx.com/docs-v5/en/ and the change log
  https://www.okx.com/docs-v5/log_en/ (read on 2026-11-26), sections
  WebSocket (connect, subscribe), Order Book Trading Market Data, Public
  Data and "WebSocket port 8443 discontinuation".

  Connections: one TsgcWS_API_OKX and client per endpoint, because the
  component routes a connection to one path: /ws/v5/public carries books,
  trades, tickers, mark-price and funding-rate, /ws/v5/business carries
  candle<bar>. The component URLs use port 443: OKX stopped accepting
  port 8443 on the public internet on 2026-10-31 (notice 64010, "Please
  migrate to port 443"). The heartbeat of the component sends the text
  ping after 15 s without a message (OKX closes a connection that stays
  silent for 30 s) and the pong answer is dropped by the sink.

  Subscriptions: one entry per channel and instId. DoSubscribe and
  DoUnsubscribe only queue; the engine tick sends every queued unsubscribe
  and subscribe of an endpoint in one frame each (BeginBatch and EndBatch
  of the component: one of the 480 operations OKX allows per connection
  and hour). Resubscribe of the component is off: the adapter owns the
  list, a down marks every entry of that endpoint unsent and the next up
  sends them again. The session follows /ws/v5/public only: its down resets
  the books and the resubscribe after the up brings a new snapshot. A
  /ws/v5/business reconnect leaves the books alone.

  Books: channel books (400 levels, snapshot then updates every 100 ms),
  sequence policy bspOKX of sgcTrader_OrderBook (prevSeqId must equal the
  previous seqId; seqId = prevSeqId with no levels is the keep alive). A
  gap or a sequence reset makes the order book ask for a resync: the
  adapter drops the books channel of that instrument and takes it again in
  the next frame, and OKX answers with a new snapshot on the stream (one
  resync at a time per book, until that snapshot arrives).

  Market data: tickers (SPOT and SWAP, bid and ask sizes in base units),
  trades, candle<bar> (1H, 2H, 4H as sent, 6H and longer in their UTC
  forms such as 1Dutc, so the bars open at 00:00 UTC as on the other
  venues), mark-price and funding-rate (SWAP only, merged into the stored
  funding). REST, public and unsigned: GET /api/v5/public/instruments for
  SPOT and SWAP (one job, the default Lv1 fee rates of
  sgcTrader_OKX_Parse), GET /api/v5/market/candles (the newest bars, at
  most 300) and GET /api/v5/market/history-candles (older bars, at most
  300; after = records earlier than that time) paged back in time.

  Request keys (see Adapter rules in sgcTrader_Broker), parameters in
  name order:
  - GET /api/v5/public/instruments?instType=SPOT (and SWAP), bucket
  instruments
  - GET /api/v5/market/candles?bar=<bar>&instId=<instId>&limit=<n>, bucket
  candles
  - GET /api/v5/market/history-candles?after=<ms>&bar=<bar>&instId=<instId>
  &limit=<n>, bucket history-candles

  Private (phase 6.3d), OKX docs read on 2026-11-26: Overview (REST
  Authentication, WebSocket Login, Demo Trading Services) and Trading
  Account (Get positions, Get balance, Set leverage). The Order Book
  Trading Trade section was cut off in that fetch: its paths and answers
  follow the phase 6.3a read cited in sgcTrader_OKX_Parse.
  - Session: a third connection, /ws/v5/private. The API key, secret and
  passphrase are set on that component only, so it sends the login itself
  on every connect (sgcWebSockets #3099) and the public endpoints never
  log in. The login answer with code 0 is NotifyAuthenticated and the
  adapter subscribes orders, positions (instType ANY) and account in one
  frame; the three subscribe answers are NotifyPrivateReady, which starts
  the reconcile. An error event before the login succeeded is
  NotifyAuthFailed and stops the private connection (a refused key does
  not heal by retrying).
  - Order entry over REST, signed by TsgcHTTP_API_OKX (OK-ACCESS headers):
  every outcome is one HTTP answer that the request keys and fixtures
  replay, and the private stream reports the state changes. The WebSocket
  op order would add an op answer router and instIdCode (#3098) for
  nothing REST does not give, so instIdCode is not kept. POST
  /api/v5/trade/order (tdMode cash for SPOT, cross or isolated for SWAP;
  sz in contracts for SWAP; market, limit, post_only, fok, ioc; a SPOT
  market order carries tgtCcy base_ccy so sz is the base quantity),
  amend-order (native amend), cancel-order, cancel-batch-orders (per
  symbol, at most 20 orders per request), GET /api/v5/trade/order by
  clOrdId (query) and the reconcile GET /api/v5/trade/orders-pending,
  /api/v5/account/positions and /api/v5/account/balance. Stop and take
  profit orders (stop market, stop limit, take profit market and limit)
  are OKX conditional algo orders: POST /api/v5/trade/order-algo
  (slTriggerPx and slOrdPx or tpTriggerPx and tpOrdPx, ordPx -1 for the
  market kinds, trigger price type last, algoClOrdId = the client order
  id), amend-algos (native amend of the size and the order price),
  cancel-algos, GET /api/v5/trade/order-algo by algoClOrdId, GET
  /api/v5/trade/orders-algo-pending?ordType=conditional in the reconcile
  and the orders-algo channel (live, effective, canceled, order_failed).
  The order a triggered one places carries its algoClOrdId and stays the
  same app order; cancel, amend and query then use its ordId (docs: Order
  Book Trading, Algo Trading, fetched 2026-11-26). The public calls stay
  unsigned.
  - Margin mode: OKX has no margin type per symbol, the mode is the tdMode
  of each SWAP order. SetMarginMode stores it per symbol for the next
  orders and for set-leverage and is refused while a position of the other
  mode is open; an open position gives its own mode.
  - Only the net position mode is supported: a long or short posSide fails
  the reconcile.
  - Demo trading (TestNet): the header x-simulated-trading: 1 on REST and
  the wspap.okx.com hosts on the three connections (IsDemo).
  - A cancel answered "order does not exist" (51400, 51503, 51603) queries
  the order by clOrdId and is never resent (the r20869 rule).
  Private request keys: POST /api/v5/trade/order, amend-order and
  cancel-order ?clOrdId=<id>&instId=<instId>, POST
  /api/v5/trade/cancel-batch-orders?instId=<instId>, GET
  /api/v5/trade/order?clOrdId=<id>&instId=<instId>, GET
  /api/v5/trade/orders-pending, GET /api/v5/account/positions, GET
  /api/v5/account/balance and POST
  /api/v5/account/set-leverage?instId=<instId>&lever=<n>&mgnMode=<mode>. }

interface

uses
  System.SysUtils, System.Classes, System.SyncObjs, System.StrUtils,
  System.Generics.Collections,
  // sgc
  sgcWebSocket_Types, sgcWebSocket_Classes, sgcWebSocket,
  sgcWebSocket_API_OKX, sgcHTTP_API, sgcHTTP_API_OKX, sgcTrader_Decimal,
  sgcTrader_Types, sgcTrader_Instruments, sgcTrader_OrderBook,
  sgcTrader_Candles, sgcTrader_RateLimit, sgcTrader_Clock, sgcTrader_Broker,
  sgcTrader_Timeouts,
  sgcTrader_OKX_Parse, sgcTrader_Log;

const
  CS_SGCTRADER_OKX_BROKER_ID = 'okx';
  CS_SGCTRADER_OKX_BOOK_CAPACITY = 400;
  { the maximum of the limit parameter per request, OKX API v5 docs
    (fetched 2026-11-26), Order Book Trading, Market Data: "GET /
    Candlesticks" and "GET / Candlesticks history" both say "The maximum
    is 300" }
  CS_SGCTRADER_OKX_CANDLES_LIMIT = 300;
  CS_SGCTRADER_OKX_HISTORY_LIMIT = 300;
  { REST rate limit buckets, requests per CS_SGCTRADER_OKX_RATE_WINDOW_MS,
    from the "Rate Limit" lines of the same docs: Public Data, "Get
    instruments" 20 requests per 2 seconds, rule IP + Instrument Type (the
    SPOT and SWAP loads share one bucket, stricter than the doc); Market
    Data, "GET / Candlesticks" 40 requests per 2 seconds, rule IP, and
    "GET / Candlesticks history" 20 requests per 2 seconds, rule IP }
  CS_SGCTRADER_OKX_BUCKET_INSTRUMENTS = 'instruments';
  CS_SGCTRADER_OKX_BUCKET_CANDLES = 'candles';
  CS_SGCTRADER_OKX_BUCKET_HISTORY = 'history-candles';
  CS_SGCTRADER_OKX_RATE_INSTRUMENTS = 20;
  CS_SGCTRADER_OKX_RATE_CANDLES = 40;
  CS_SGCTRADER_OKX_RATE_HISTORY = 20;
  CS_SGCTRADER_OKX_RATE_WINDOW_MS = 2000;
  { inbound channels }
  CS_SGCTRADER_OKX_CH_PUBLIC = 'pub';
  CS_SGCTRADER_OKX_CH_PUBLIC_CONN = 'pubconn';
  CS_SGCTRADER_OKX_CH_BUSINESS = 'biz';
  CS_SGCTRADER_OKX_CH_BUSINESS_CONN = 'bizconn';
  CS_SGCTRADER_OKX_CONN_UP = 'up';
  CS_SGCTRADER_OKX_CONN_DOWN = 'down';
  CS_SGCTRADER_OKX_CONN_ERROR = 'error ';
  { a graceful close of the peer: a disconnect, its down item follows }
  CS_SGCTRADER_OKX_CONN_CLOSED = 'closed ';
  CS_SGCTRADER_OKX_CH_PRIVATE = 'priv';
  CS_SGCTRADER_OKX_CH_PRIVATE_CONN = 'privconn';
  { REST rate limit buckets of the private calls, requests per
    CS_SGCTRADER_OKX_RATE_WINDOW_MS: place, amend, cancel and the order
    queries 60 per 2 s (Trade, one shared bucket, stricter than the doc),
    Get positions and Get balance 10 per 2 s, Set leverage 20 per 2 s
    (Trading Account) }
  CS_SGCTRADER_OKX_BUCKET_TRADE = 'trade';
  CS_SGCTRADER_OKX_BUCKET_ACCOUNT = 'account';
  CS_SGCTRADER_OKX_BUCKET_LEVERAGE = 'set-leverage';
  CS_SGCTRADER_OKX_RATE_TRADE = 60;
  CS_SGCTRADER_OKX_RATE_ACCOUNT = 10;
  CS_SGCTRADER_OKX_RATE_LEVERAGE = 20;
  { orders per cancel-batch-orders request }
  CS_SGCTRADER_OKX_CANCEL_BATCH_MAX = 20;
  { the reconcile lists, OKX API v5 docs (fetched 2026-11-26), Order Book
    Trading, Trade, "GET / Order List" (GET /api/v5/trade/orders-pending)
    and Algo Trading, "GET / Algo order list" (GET
    /api/v5/trade/orders-algo-pending): limit "The maximum is 100; The
    default is 100", after "Pagination of data to return records earlier
    than the requested ordId" (the algoId for the algo list). A list is read
    page by page until a page holds fewer than PAGE records; a list still
    full after MAX_PAGES pages fails the reconcile (trading stays blocked)
    instead of reconciling a partial list. Positions and balance are not
    paged (Get positions takes instType, instId and posId, Get balance ccy) }
  CS_SGCTRADER_OKX_RECONCILE_PAGE = 100;
  CS_SGCTRADER_OKX_RECONCILE_MAX_PAGES = 50;
  { GET /api/v5/trade/fills (Trading, Trade, "GET / Transaction details
    (last 3 days)"): limit "The maximum is 100; The default is 100", after
    "Pagination of data to return records earlier than the requested
    billId". The trades of one order are read page by page until a page
    holds fewer than PAGE records, at most MAX_PAGES pages }
  CS_SGCTRADER_OKX_FILLS_PAGE = 100;
  CS_SGCTRADER_OKX_FILLS_MAX_PAGES = 10;

type
  TsgcTraderOKXEndpoint = (oepPublic, oepBusiness, oepPrivate);

  { an item of the cancel-batch-orders answer }
  TsgcTraderOKXBatchItem = record
    ClOrdId: string;
    SCode: Integer;
    SMsg: string;
  end;

  TsgcTraderBroker_OKX = class(TsgcTraderBroker)
  private type
    TStreamEntry = record
      Symbol: string;
      Stream: TsgcTraderStream;
      Endpoint: TsgcTraderOKXEndpoint;
      Channel: string;
      InstId: string;
      { the subscribe frame was sent on the current connection }
      Sent: Boolean;
      { books: a resync waits for the snapshot of the new subscription }
      AwaitSnapshot: Boolean;
    end;

    { owns one client and its API component, one per endpoint; its socket
      events reach the engine only while its generation is the current one
      of its endpoint (events: socket threads; the rest: engine worker or
      destructor) }
    TSink = class
    private
      FBroker: TsgcTraderBroker_OKX;
      FWS: TsgcWS_API_OKX;
      FClient: TsgcWebSocketClient;
      FEndpoint: TsgcTraderOKXEndpoint;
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
    { engine worker: the current sink of each endpoint }
    FSinks: array [TsgcTraderOKXEndpoint] of TSink;
    { stopped sinks, freed once their stop has completed (DoTick) or by
      the destructor }
    FRetired: TsgcTraderRetiredSinks;
    { connection generation of each endpoint: the engine worker changes it
      with TInterlocked, the socket threads read it }
    FGens: array [TsgcTraderOKXEndpoint] of Integer;
    { engine worker only }
    FUp: array [TsgcTraderOKXEndpoint] of Boolean;
    { key: channel|instId }
    FStreams: TDictionary<string, TStreamEntry>;
    { sent entries waiting for their unsubscribe frame }
    FDropped: array [TsgcTraderOKXEndpoint] of TList<TStreamEntry>;
    FMarkets: TList<TsgcTraderOKXMarket>;
    FBook: TsgcTraderOKXBook;
    FTrades: TArray<TsgcTraderTrade>;
    FCandles: TArray<TsgcTraderCandle>;
    { SetCredentials (owner thread) and the clients made on the workers }
    FCredLock: TCriticalSection;
    FApiKey: string;
    FApiSecret: string;
    FPassphrase: string;
    FTestNet: Boolean;
    { engine worker: the private session }
    FLoggedIn: Boolean;
    FPrivateReady: Boolean;
    FPrivateAcks: set of TsgcTraderOKXChannel;
    { engine worker: the margin mode of the next SWAP orders of a symbol }
    FMarginModes: TDictionary<string, TsgcTraderMarginMode>;
    { engine worker: the ordId of the order placed by a triggered stop or
      take profit, by algoClOrdId }
    FAlgoChildren: TDictionary<string, string>;
    { engine worker: the trades applied (ordId:tradeId) and the quantity
      applied from them, by ordId }
    FFillIds: TDictionary<string, Boolean>;
    FFillQty: TDictionary<string, TsgcTraderDecimal>;
    function DoCost(const aBucket: string; aCount: Integer = 1)
      : TsgcTraderRateCost;
    function DoSend(aClient: TObject; const aKey, aPath, aData: string;
      aPost, aSigned: Boolean): string;
    { GET; raises on a non zero OKX code }
    function DoFetch(aClient: TObject; const aKey, aPath, aQuery: string;
      aSigned: Boolean = False): string;
    { signed GET of every page of a reconcile list: the first request as
      before (its default limit is the page), then after = the aIdField of
      the last record and limit; each later page waits for its cost in the
      trade bucket; raises on a malformed page and past the page cap }
    function DoFetchPages(aClient: TObject; const aPath, aQuery, aIdField,
      aWhat: string): TArray<string>;
    function DoErrorText(E: Exception): string;
    function DoRestError(const aWhat, aSymbol: string): TsgcTraderRestError;
    procedure DoCandlePage(const aSymbol: string;
      const aMarket: TsgcTraderOKXMarket; aInterval: TsgcTraderInterval;
      aEndTime: Int64; aRemaining: Integer);
    function DoCreateSink(aEndpoint: TsgcTraderOKXEndpoint): TSink;
    procedure DoRetire(aEndpoint: TsgcTraderOKXEndpoint);
    procedure DoConnect(aEndpoint: TsgcTraderOKXEndpoint);
    { socket threads, through a current sink: they only queue }
    procedure DoSocketPush(const aChannel, aRaw: string);
    { engine worker }
    procedure DoFlush(aEndpoint: TsgcTraderOKXEndpoint);
    procedure DoResetSent(aEndpoint: TsgcTraderOKXEndpoint);
    procedure DoSnapshotArrived(const aInstId: string);
    function DoMarketOf(const aRoute: TsgcTraderOKXRoute;
      out aMarket: TsgcTraderOKXMarket): Boolean;
    procedure DoHandleMarketData(aEndpoint: TsgcTraderOKXEndpoint;
      const aRaw: string);
    procedure DoHandleConn(aEndpoint: TsgcTraderOKXEndpoint;
      const aRaw: string);
    function DoVenueError(E: Exception; out aError: TsgcTraderOKXError)
      : Boolean;
    function DoIsDefinite(E: Exception): Boolean;
    procedure DoPenalize(E: Exception);
    procedure DoOrderError(const aClientOrderId, aSymbol: string; E: Exception);
    function DoMarginModeOf(const aSymbol: string): TsgcTraderMarginMode;
    procedure DoHandlePrivate(const aRaw: string);
    procedure DoHandlePrivateConn(const aRaw: string);
    procedure DoSubscribePrivate;
    procedure DoCancelBatch(const aSymbol: string; const aIds: TArray<string>);
    { query by clOrdId; aAfterCancel: the reconcile of a cancel answered
      with order does not exist, a final answer is reported as info }
    procedure DoQueryByClientId(const aOrder: TsgcTraderOrder;
      aAfterCancel: Boolean);
    { engine worker: a cancel answered 51400, 51503 or 51603 }
    procedure DoCancelUnknown(const aClientOrderId, aReason: string);
    { engine worker: the query of DoCancelUnknown answered 51603 }
    procedure DoCancelNotFound(const aClientOrderId, aSymbol: string);
    procedure DoUpdatePosition(const aSymbol: string; aLeverage: Integer);
    { engine worker: the stop and take profit orders (OKX algo orders) }
    procedure DoSendAlgoOrder(const aOrder: TsgcTraderOrder;
      const aInstrument: TsgcTraderInstrument);
    procedure DoSendAlgoAmend(const aOrder: TsgcTraderOrder;
      const aInstrument: TsgcTraderInstrument;
      const aNewPrice, aNewQty: TsgcTraderDecimal);
    procedure DoSendAlgoCancel(const aOrder: TsgcTraderOrder;
      const aInstrument: TsgcTraderInstrument);
    { by algoClOrdId, or by the ordId of the order it placed once triggered }
    procedure DoQueryAlgo(const aOrder: TsgcTraderOrder; aAfterCancel: Boolean);
    { an orders-algo item; aQueried: the answer of DoQueryAlgo }
    procedure DoApplyAlgo(const aUpdate: TsgcTraderOKXAlgoUpdate;
      aQueried, aAfterCancel: Boolean);
    { the order placed by a triggered algo order stays its app order: kind,
      trigger and limit price are kept, its ordId is remembered }
    procedure DoMergeChild(var aOrder: TsgcTraderOrder);
    procedure DoAcquirePage(const aWhat: string);
    function DoFetchFillsPage(aClient: TObject;
      const aInstType, aInstId, aOrdId, aAfter: string): string;
    procedure DoApplyFillOnce(const aFill: TsgcTraderFill);
    procedure DoCheckFills(const aOrder: TsgcTraderOrder);
    procedure DoFetchFills(const aOrder: TsgcTraderOrder; const aOrdId: string);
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
    procedure DoResyncBook(const aSymbol: string); override;
    function DoDropPublic: Boolean; override;
    function DoPublicKeepAliveMs: Int64; override;
    function DoSequencePolicy(const aSymbol: string)
      : TsgcTraderBookSeqPolicy; override;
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
  public
    constructor Create(const aBrokerId, aProfile: string;
      const aTimeSource: TsgcTraderTimeSource = nil);
    destructor Destroy; override;
    { market, limit and limit maker (post_only); IOC and FOK limits; stop
      market, stop limit, take profit market and take profit limit as OKX
      conditional algo orders }
    function SupportedOrderKinds: TsgcTraderOrderKinds; override;
    { owner thread, before Start: the API key, secret and passphrase;
      HasCredentials is True when the three are set }
    procedure SetCredentials(const aApiKey, aApiSecret, aPassphrase: string);
    { owner thread, before Start: OKX demo trading }
    property TestNet: Boolean read FTestNet write FTestNet;
  end;

  { the OKX bar of an interval: 1s to 4H as sent, 6Hutc, 12Hutc, 1Dutc,
    1Wutc and 1Mutc }
function sgcTraderOKXBarName(aInterval: TsgcTraderInterval): string;
function sgcTraderOKXTryBarToInterval(const aBar: string;
  out aInterval: TsgcTraderInterval): Boolean;
{ the channels of a subscription: books, trades, tickers (plus mark-price
  and funding-rate for SWAP) and candle<bar> }
function sgcTraderOKXStreamChannels(aKind: TsgcTraderMarketKind;
  aStream: TsgcTraderStream; aInterval: TsgcTraderInterval): TArray<string>;
{ candle channels are on /ws/v5/business, the others on /ws/v5/public }
function sgcTraderOKXChannelEndpoint(const aChannel: string)
  : TsgcTraderOKXEndpoint;

{ configures the client and the OKX API component of an endpoint as the
  adapter runs them and links them; RawMessages: every frame reaches
  OnMessage of the client as received, otherwise the component parses
  every text and only raises its typed events and the books, trades,
  tickers and candles stay empty }
procedure sgcTraderOKXSetupSocket(aClient: TsgcWebSocketClient;
  aWS: TsgcWS_API_OKX; aEndpoint: TsgcTraderOKXEndpoint;
  aDemo: Boolean = False);

{ request bodies (exact JSON, decimals as sent, sz in contracts for SWAP);
  they raise EsgcTraderBroker for what OKX cannot take }
function sgcTraderOKXMarginModeName(aMode: TsgcTraderMarginMode): string;
function sgcTraderOKXOrderBody(const aOrder: TsgcTraderOrder;
  const aInstrument: TsgcTraderInstrument;
  aMarginMode: TsgcTraderMarginMode): string;
{ a zero price or quantity leaves that part as it is }
function sgcTraderOKXAmendBody(const aOrder: TsgcTraderOrder;
  const aInstrument: TsgcTraderInstrument;
  const aNewPrice, aNewQty: TsgcTraderDecimal;
  const aOrdId: string = ''): string;
function sgcTraderOKXCancelBody(const aInstId, aClientOrderId: string;
  const aOrdId: string = ''): string;
function sgcTraderOKXCancelBatchBody(const aInstId: string;
  const aClientOrderIds: array of string): string;
{ stop market, stop limit, take profit market and take profit limit: the
  OKX conditional algo orders }
function sgcTraderOKXIsAlgoOrder(aType: TsgcTraderOrderType): Boolean;
{ POST /api/v5/trade/order-algo: ordType conditional, slTriggerPx and
  slOrdPx (stop) or tpTriggerPx and tpOrdPx (take profit), -1 for the
  market kinds, trigger price type last; sz in contracts for SWAP }
function sgcTraderOKXAlgoOrderBody(const aOrder: TsgcTraderOrder;
  const aInstrument: TsgcTraderInstrument;
  aMarginMode: TsgcTraderMarginMode): string;
{ POST /api/v5/trade/amend-algos: newSz, and a new order price with the
  trigger it keeps }
function sgcTraderOKXAlgoAmendBody(const aOrder: TsgcTraderOrder;
  const aInstrument: TsgcTraderInstrument;
  const aNewPrice, aNewQty: TsgcTraderDecimal): string;
{ POST /api/v5/trade/cancel-algos, one order }
function sgcTraderOKXAlgoCancelBody(const aInstId, aClientOrderId
  : string): string;
function sgcTraderOKXLeverageBody(const aInstId: string; aLeverage: Integer;
  aMarginMode: TsgcTraderMarginMode): string;
{ answers: False on malformed JSON }
function sgcTraderOKXParseBatchAnswer(const aBody: string;
  out aItems: TArray<TsgcTraderOKXBatchItem>): Boolean;
function sgcTraderOKXParseLeverage(const aBody: string;
  out aLeverage: Integer): Boolean;

implementation

uses
  System.JSON,
  // sgc
  sgcWebSocket_Client_Base, sgcWebSocket_Classes_Indy, sgcTrader_Broker_Binance,
  sgcTrader_Binance_Parse;

const
  CS_OKX_BAR: array [TsgcTraderInterval] of string = ('1s', '1m', '3m', '5m',
    '15m', '30m', '1H', '2H', '4H', '6Hutc', '12Hutc', '1Dutc',
    '1Wutc', '1Mutc');
  CS_OKX_CH_BOOKS = 'books';
  CS_OKX_CH_TRADES = 'trades';
  CS_OKX_CH_TICKERS = 'tickers';
  CS_OKX_CH_MARK_PRICE = 'mark-price';
  CS_OKX_CH_FUNDING = 'funding-rate';
  CS_OKX_CH_CANDLE = 'candle';
  { keep alive, OKX API v5 docs, Overview, WebSocket, Connect (fetched
    2026-11-26): the connection breaks when no subscription is made or
    nothing is pushed for more than 30 seconds; after N seconds without
    a message (N less than 30) send the string ping and expect pong.
    TsgcWS_API_OKX enables the HeartBeat of the client on connect:
    Interval 15 s, only when no message arrived in that interval }
  CS_OKX_PONG = 'pong';
  CS_OKX_PATH_INSTRUMENTS = '/api/v5/public/instruments';
  CS_OKX_PATH_CANDLES = '/api/v5/market/candles';
  CS_OKX_PATH_HISTORY = '/api/v5/market/history-candles';
  CS_OKX_PATH_ORDER = '/api/v5/trade/order';
  CS_OKX_PATH_AMEND = '/api/v5/trade/amend-order';
  CS_OKX_PATH_CANCEL = '/api/v5/trade/cancel-order';
  CS_OKX_PATH_CANCEL_BATCH = '/api/v5/trade/cancel-batch-orders';
  CS_OKX_PATH_PENDING = '/api/v5/trade/orders-pending';
  CS_OKX_PATH_FILLS = '/api/v5/trade/fills';
  CS_OKX_PATH_POSITIONS = '/api/v5/account/positions';
  CS_OKX_PATH_BALANCE = '/api/v5/account/balance';
  CS_OKX_PATH_LEVERAGE = '/api/v5/account/set-leverage';
  CS_OKX_PATH_ALGO = '/api/v5/trade/order-algo';
  CS_OKX_PATH_ALGO_AMEND = '/api/v5/trade/amend-algos';
  CS_OKX_PATH_ALGO_CANCEL = '/api/v5/trade/cancel-algos';
  CS_OKX_PATH_ALGO_PENDING = '/api/v5/trade/orders-algo-pending';
  CS_OKX_PRIVATE_CHANNELS = [ocOrders, ocOrdersAlgo, ocPositions, ocAccount];
  { longest wait of the destructor for a start or stop thread of a client }
  CS_OKX_QUIESCE_MS = 30000;
  CS_ENDPOINT_NAME: array [TsgcTraderOKXEndpoint] of string =
    ('public endpoint', 'business endpoint', 'private endpoint');

type
  TsgcTraderOKXWS = class(TsgcWS_API_OKX)
  public
    property NotifyEvents;
    property RawMessages;
  end;

  { reaches the unsigned GET of the component for the public calls }
  TsgcTraderOKXRest = class(TsgcHTTP_API_OKX)
  end;

  { the client of a sink: TsgcTraderWSClient tracks its start and stop
    requests }
  TsgcTraderOKXClient = class(TsgcTraderWSClient)
  end;

  TsgcTraderOKXLevels = array [0 .. $FFFFFF] of TsgcTraderBookLevel;
  PsgcTraderOKXLevels = ^TsgcTraderOKXLevels;

function sgcTraderOKXBarName(aInterval: TsgcTraderInterval): string;
begin
  Result := CS_OKX_BAR[aInterval];
end;

function sgcTraderOKXTryBarToInterval(const aBar: string;
  out aInterval: TsgcTraderInterval): Boolean;
var
  vInterval: TsgcTraderInterval;
begin
  for vInterval := Low(TsgcTraderInterval) to High(TsgcTraderInterval) do
    if CS_OKX_BAR[vInterval] = aBar then
    begin
      aInterval := vInterval;
      Exit(True);
    end;
  aInterval := ti1m;
  Result := False;
end;

function sgcTraderOKXStreamChannels(aKind: TsgcTraderMarketKind;
  aStream: TsgcTraderStream; aInterval: TsgcTraderInterval): TArray<string>;
begin
  case aStream of
    stTicker:
      if aKind = tmkLinearPerp then
        Result := [CS_OKX_CH_TICKERS, CS_OKX_CH_MARK_PRICE, CS_OKX_CH_FUNDING]
      else
        Result := [CS_OKX_CH_TICKERS];
    stBook:
      Result := [CS_OKX_CH_BOOKS];
    stTrades:
      Result := [CS_OKX_CH_TRADES];
  else
    Result := [CS_OKX_CH_CANDLE + sgcTraderOKXBarName(aInterval)];
  end;
end;

function sgcTraderOKXChannelEndpoint(const aChannel: string)
  : TsgcTraderOKXEndpoint;
begin
  if StartsStr(CS_OKX_CH_CANDLE, aChannel) then
    Result := oepBusiness
  else
    Result := oepPublic;
end;

{ TsgcTraderOKXClient }

procedure sgcTraderOKXSetupSocket(aClient: TsgcWebSocketClient;
  aWS: TsgcWS_API_OKX; aEndpoint: TsgcTraderOKXEndpoint; aDemo: Boolean);
begin
  aClient.NotifyEvents := neNoSync;
  // SChannel as the other adapters: the app ships no OpenSSL libraries
  aClient.TLSOptions.IOHandler := iohSChannel;
  sgcTraderSetConnectTimeouts(aClient);
  sgcTraderBinanceSetWatchDog(aClient.WatchDog);
  // ... NotifyEvents and RawMessages are protected in the component: the
  // ... subclass publishes them
  TsgcTraderOKXWS(aWS).NotifyEvents := neNoSync;
  // ... without it the component parses every text and only raises its
  // ... typed events: the client OnMessage would never see the pushes
  TsgcTraderOKXWS(aWS).RawMessages := True;
  aWS.OKX.IsBusiness := aEndpoint = oepBusiness;
  aWS.OKX.IsPrivate := aEndpoint = oepPrivate;
  // ... demo trading: the wspap.okx.com hosts
  aWS.OKX.IsDemo := aDemo;
  // ... the adapter owns the subscription list and sends it after every up
  aWS.OKX.Resubscribe := False;
  aWS.Client := aClient;
end;

{ TsgcTraderBroker_OKX.TSink }

destructor TsgcTraderBroker_OKX.TSink.Destroy;
begin
  if FClient <> nil then
  begin
    FClient.WatchDog.Enabled := False;
    // ... a start or stop thread may still be queued or connecting
    TsgcTraderWSClient(FClient).WaitIdle(CS_OKX_QUIESCE_MS);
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
  try
    FreeAndNil(FWS);
    FreeAndNil(FClient);
  except
    // ... stopping: nothing left to report to
  end;
  inherited;
end;

function TsgcTraderBroker_OKX.TSink.DoCurrent: Boolean;
begin
  // ... an aligned Integer read is atomic
  Result := FGeneration = FBroker.FGens[FEndpoint];
end;

procedure TsgcTraderBroker_OKX.TSink.DoPush(const aChannel, aRaw: string);
begin
  if DoCurrent then
    FBroker.DoSocketPush(aChannel, aRaw);
end;

procedure TsgcTraderBroker_OKX.TSink.DoStart;
begin
  TsgcTraderWSClient(FClient).Request(True);
end;

procedure TsgcTraderBroker_OKX.TSink.DoStop;
begin
  TsgcTraderWSClient(FClient).Request(False);
end;

function TsgcTraderBroker_OKX.TSink.DoStopped: Boolean;
begin
  // ... Active reads the connection pointer of the client, it does not
  // ... touch the socket
  Result := (FClient = nil) or (TsgcTraderWSClient(FClient).Idle and
    not FClient.Active);
end;

procedure TsgcTraderBroker_OKX.TSink.OnConnect(Connection: TsgcWSConnection);
begin
  if DoCurrent then
    DoPush(FConnChannel, CS_SGCTRADER_OKX_CONN_UP)
  else
    // ... a start that ran after the stop of a retired client: close it
    DoStop;
end;

procedure TsgcTraderBroker_OKX.TSink.OnDisconnect(Connection: TsgcWSConnection;
  Code: Integer);
begin
  DoPush(FConnChannel, CS_SGCTRADER_OKX_CONN_DOWN);
end;

procedure TsgcTraderBroker_OKX.TSink.OnMessage(Connection: TsgcWSConnection;
  const Text: string);
begin
  // ... the answer to the heartbeat ping of the component
  if Text = CS_OKX_PONG then
  begin
    // ... the liveness of a quiet public connection (DoPublicKeepAliveMs)
    if FConnChannel <> CS_SGCTRADER_OKX_CH_PRIVATE_CONN then
      FBroker.NotifyPublicMessage(0);
    Exit;
  end;
  DoPush(FDataChannel, Text);
end;

procedure TsgcTraderBroker_OKX.TSink.OnError(Connection: TsgcWSConnection;
  const Error: string);
begin
  DoPush(FConnChannel, CS_SGCTRADER_OKX_CONN_ERROR + Error);
end;

procedure TsgcTraderBroker_OKX.TSink.OnException(Connection: TsgcWSConnection;
  E: Exception);
begin
  // ... a failed connect arrives here (no connection, no OnError)
  // ... a graceful close of the venue is a disconnect, not an error
  DoPush(FConnChannel, sgcTraderSocketExceptionItem(E,
    CS_SGCTRADER_OKX_CONN_ERROR, CS_SGCTRADER_OKX_CONN_CLOSED));
end;

procedure TsgcTraderBroker_OKX.TSink.OnBeforeWatchDog(Sender: TObject;
  var Handled: Boolean);
begin
  // ... the WatchDog keeps its timer and attempts; its start goes through
  // ... DoStart so the destructor knows about the thread
  Handled := True;
  if DoCurrent and not FClient.Active then
    DoStart;
end;

{ TsgcTraderBroker_OKX }

constructor TsgcTraderBroker_OKX.Create(const aBrokerId, aProfile: string;
  const aTimeSource: TsgcTraderTimeSource);
var
  vEndpoint: TsgcTraderOKXEndpoint;
begin
  inherited Create(aBrokerId, aProfile, aTimeSource);
  SetCapabilities([bcSpot, bcLinearPerp, bcAmend, bcDemo, bcLeverage,
    bcMarginMode], CS_SGCTRADER_OKX_CLORDID_MAX);
  RateLimiter.AddBucket(CS_SGCTRADER_OKX_BUCKET_TRADE,
    CS_SGCTRADER_OKX_RATE_TRADE, CS_SGCTRADER_OKX_RATE_WINDOW_MS);
  RateLimiter.AddBucket(CS_SGCTRADER_OKX_BUCKET_ACCOUNT,
    CS_SGCTRADER_OKX_RATE_ACCOUNT, CS_SGCTRADER_OKX_RATE_WINDOW_MS);
  RateLimiter.AddBucket(CS_SGCTRADER_OKX_BUCKET_LEVERAGE,
    CS_SGCTRADER_OKX_RATE_LEVERAGE, CS_SGCTRADER_OKX_RATE_WINDOW_MS);
  RateLimiter.AddBucket(CS_SGCTRADER_OKX_BUCKET_INSTRUMENTS,
    CS_SGCTRADER_OKX_RATE_INSTRUMENTS, CS_SGCTRADER_OKX_RATE_WINDOW_MS);
  RateLimiter.AddBucket(CS_SGCTRADER_OKX_BUCKET_CANDLES,
    CS_SGCTRADER_OKX_RATE_CANDLES, CS_SGCTRADER_OKX_RATE_WINDOW_MS);
  RateLimiter.AddBucket(CS_SGCTRADER_OKX_BUCKET_HISTORY,
    CS_SGCTRADER_OKX_RATE_HISTORY, CS_SGCTRADER_OKX_RATE_WINDOW_MS);
  FStreams := TDictionary<string, TStreamEntry>.Create;
  for vEndpoint := Low(TsgcTraderOKXEndpoint) to High(TsgcTraderOKXEndpoint) do
    FDropped[vEndpoint] := TList<TStreamEntry>.Create;
  FMarkets := TList<TsgcTraderOKXMarket>.Create;
  FRetired := TsgcTraderRetiredSinks.Create;
  FBook.Init(CS_SGCTRADER_OKX_BOOK_CAPACITY);
  FCredLock := TCriticalSection.Create;
  FMarginModes := TDictionary<string, TsgcTraderMarginMode>.Create;
  FAlgoChildren := TDictionary<string, string>.Create;
  FFillIds := TDictionary<string, Boolean>.Create;
  FFillQty := TDictionary<string, TsgcTraderDecimal>.Create;
end;

destructor TsgcTraderBroker_OKX.Destroy;
var
  vEndpoint: TsgcTraderOKXEndpoint;
begin
  inherited;
  // ... Stop (inherited) retires them on the engine worker; a broker that was
  // ... never started may still hold some. Freeing a retired sink waits for
  // ... the start and stop threads of its client
  for vEndpoint := High(TsgcTraderOKXEndpoint)
    downto Low(TsgcTraderOKXEndpoint) do
    DoRetire(vEndpoint);
  FRetired.Free;
  FMarkets.Free;
  for vEndpoint := Low(TsgcTraderOKXEndpoint) to High(TsgcTraderOKXEndpoint) do
    FDropped[vEndpoint].Free;
  FStreams.Free;
  FMarginModes.Free;
  FAlgoChildren.Free;
  FFillIds.Free;
  FFillQty.Free;
  FCredLock.Free;
end;

function TsgcTraderBroker_OKX.DoCost(const aBucket: string; aCount: Integer)
  : TsgcTraderRateCost;
begin
  Result := TsgcTraderRateCost.Create(aBucket, aCount);
end;

function TsgcTraderBroker_OKX.DoSend(aClient: TObject;
  const aKey, aPath, aData: string; aPost, aSigned: Boolean): string;
var
  vPath, vData: string;
  vPost, vSigned: Boolean;
begin
  vPath := aPath;
  vData := aData;
  vPost := aPost;
  vSigned := aSigned;
  Result := FetchRest(aClient, aKey, function(aRestClient: TObject): string
    begin
      try
        // ... the component signs when it has the API key
        if vPost then
          Result := TsgcHTTP_API_OKX(aRestClient).PostRequest(vPath, vData)
        else if vSigned then
          Result := TsgcHTTP_API_OKX(aRestClient).GetRequest(vPath, vData)
        else
          // ... public calls unsigned: a refused key or a clock offset
          // ... never stops the market data
          Result := TsgcTraderOKXRest(aRestClient).DoHTTP_GET(vPath, vData);
      except
        on E: EsgcHTTPAPIProtocolException do
          raise EsgcTraderBrokerHttp.Create(E.ErrorCode, E.RetryAfterMs,
            E.ErrorMessage);
      end;
    end);
end;

function TsgcTraderBroker_OKX.DoFetch(aClient: TObject;
const aKey, aPath, aQuery: string; aSigned: Boolean): string;
var
  vError: TsgcTraderOKXError;
begin
  Result := DoSend(aClient, aKey, aPath, aQuery, False, aSigned);
  // ... OKX answers most refusals with HTTP 200 and a non zero code
  if sgcTraderOKXParseError(Result, vError) then
    raise EsgcTraderBroker.CreateFmt('OKX %d %s', [vError.Code, vError.Msg]);
end;

{ the record count of an OKX list answer and the aIdField of its last record }
function DoOKXPageLast(const aText, aIdField: string; out aCount: Integer;
out aLast: string): Boolean;
var
  vRoot, vData, vItem: System.JSON.TJSONValue;
begin
  Result := False;
  aCount := 0;
  aLast := '';
  vRoot := System.JSON.TJSONValue.ParseJSONValue(aText, True);
  if vRoot = nil then
    Exit;
  try
    if not(vRoot is System.JSON.TJSONObject) then
      Exit;
    vData := System.JSON.TJSONObject(vRoot).GetValue('data');
    if not(vData is System.JSON.TJSONArray) then
      Exit;
    aCount := System.JSON.TJSONArray(vData).Count;
    if aCount > 0 then
    begin
      vItem := System.JSON.TJSONArray(vData).Items[aCount - 1];
      if vItem is System.JSON.TJSONObject then
      begin
        vItem := System.JSON.TJSONObject(vItem).GetValue(aIdField);
        if vItem is System.JSON.TJSONString then
          aLast := System.JSON.TJSONString(vItem).Value;
      end;
    end;
    Result := True;
  finally
    vRoot.Free;
  end;
end;

procedure TsgcTraderBroker_OKX.DoAcquirePage(const aWhat: string);
var
  vCancel: TEvent;
begin
  if RateLimiter.Acquire([DoCost(CS_SGCTRADER_OKX_BUCKET_TRADE)],
    CS_SGCTRADER_BROKER_ACQUIRE_TIMEOUT_MS) then
    Exit;
  // ... refused because the broker stops (the CancelEvent of RateLimiter is
  // ... its stop event): the same end as a job that waits for its costs at
  // ... Stop, never a timeout
  vCancel := RateLimiter.CancelEvent;
  if Assigned(vCancel) and (vCancel.WaitFor(0) = wrSignaled) then
    raise EsgcTraderBroker.Create(CS_SGCTRADER_BROKER_STOPPED);
  raise EsgcTraderBroker.Create(aWhat + ': rate limit wait timed out');
end;

function TsgcTraderBroker_OKX.DoFetchPages(aClient: TObject;
const aPath, aQuery, aIdField, aWhat: string): TArray<string>;
var
  vQuery, vKey, vPage, vLast: string;
  vCount, vPages: Integer;
begin
  Result := nil;
  vQuery := aQuery;
  vPages := 0;
  repeat
    // ... the reconcile job pays the first page, every later page waits here
    if vPages > 0 then
      DoAcquirePage(aWhat);
    vKey := 'GET ' + aPath;
    if vQuery <> '' then
      vKey := vKey + '?' + vQuery;
    vPage := DoFetch(aClient, vKey, aPath, vQuery, True);
    Result := Result + [vPage];
    Inc(vPages);
    if not DoOKXPageLast(vPage, aIdField, vCount, vLast) then
      raise EsgcTraderBroker.Create('malformed ' + aWhat);
    if vCount < CS_SGCTRADER_OKX_RECONCILE_PAGE then
      Exit;
    if vPages >= CS_SGCTRADER_OKX_RECONCILE_MAX_PAGES then
      raise EsgcTraderBroker.CreateFmt('%s: still more after %d pages of %d, ' +
        'the list is not complete',
        [aWhat, vPages, CS_SGCTRADER_OKX_RECONCILE_PAGE]);
    if vLast = '' then
      raise EsgcTraderBroker.Create('malformed ' + aWhat + ': no ' + aIdField +
        ' in the last record of a full page');
    vQuery := aQuery;
    if vQuery <> '' then
      vQuery := vQuery + '&';
    vQuery := vQuery + 'after=' + vLast + '&limit=' +
      IntToStr(CS_SGCTRADER_OKX_RECONCILE_PAGE);
  until False;
end;

function TsgcTraderBroker_OKX.DoErrorText(E: Exception): string;
begin
  if E is EsgcTraderBrokerHttp then
    Result := 'HTTP ' + IntToStr(EsgcTraderBrokerHttp(E).Status) + ' ' +
      Copy(EsgcTraderBrokerHttp(E).Body, 1, 200)
  else
    Result := E.Message;
end;

function TsgcTraderBroker_OKX.DoRestError(const aWhat, aSymbol: string)
  : TsgcTraderRestError;
var
  vWhat, vSymbol: string;
begin
  vWhat := aWhat;
  vSymbol := aSymbol;
  Result := procedure(E: Exception)
    begin
      if E is EsgcTraderBrokerHttp then
        PenalizeHttp(EsgcTraderBrokerHttp(E).Status, EsgcTraderBrokerHttp(E)
          .RetryAfterMs);
      ReportMessage(bekError, vSymbol, vWhat + ': ' + DoErrorText(E));
    end;
end;

function TsgcTraderBroker_OKX.DoCreateSink
  (aEndpoint: TsgcTraderOKXEndpoint): TSink;
var
  vClient: TsgcTraderOKXClient;
  vWS: TsgcTraderOKXWS;
begin
  Result := TSink.Create;
  try
    Result.FBroker := Self;
    Result.FEndpoint := aEndpoint;
    // ... from here on the events of the earlier sinks of the endpoint are
    // ... stale
    Result.FGeneration := TInterlocked.Increment(FGens[aEndpoint]);
    if aEndpoint = oepPrivate then
    begin
      Result.FConnChannel := CS_SGCTRADER_OKX_CH_PRIVATE_CONN;
      Result.FDataChannel := CS_SGCTRADER_OKX_CH_PRIVATE;
    end
    else if aEndpoint = oepBusiness then
    begin
      Result.FConnChannel := CS_SGCTRADER_OKX_CH_BUSINESS_CONN;
      Result.FDataChannel := CS_SGCTRADER_OKX_CH_BUSINESS;
    end
    else
    begin
      Result.FConnChannel := CS_SGCTRADER_OKX_CH_PUBLIC_CONN;
      Result.FDataChannel := CS_SGCTRADER_OKX_CH_PUBLIC;
    end;
    vClient := TsgcTraderOKXClient.Create(nil);
    Result.FClient := vClient;
    vWS := TsgcTraderOKXWS.Create(nil);
    Result.FWS := vWS;
    vClient.OnConnect := Result.OnConnect;
    vClient.OnDisconnect := Result.OnDisconnect;
    vClient.OnMessage := Result.OnMessage;
    vClient.OnError := Result.OnError;
    vClient.OnException := Result.OnException;
    vClient.OnBeforeWatchDog := Result.OnBeforeWatchDog;
    sgcTraderOKXSetupSocket(vClient, vWS, aEndpoint, FTestNet);
    if aEndpoint = oepPrivate then
    begin
      // ... only this component logs in, on every connect
      FCredLock.Enter;
      try
        vWS.OKX.ApiKey := FApiKey;
        vWS.OKX.ApiSecret := FApiSecret;
        vWS.OKX.Passphrase := FPassphrase;
      finally
        FCredLock.Leave;
      end;
    end;
  except
    Result.Free;
    raise;
  end;
end;

procedure TsgcTraderBroker_OKX.DoRetire(aEndpoint: TsgcTraderOKXEndpoint);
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

procedure TsgcTraderBroker_OKX.DoConnect(aEndpoint: TsgcTraderOKXEndpoint);
begin
  if FSinks[aEndpoint] = nil then
    FSinks[aEndpoint] := DoCreateSink(aEndpoint);
  // ... returns at once: a thread of the component connects and every
  // ... outcome (up, down, error) comes back as a conn item
  FSinks[aEndpoint].DoStart;
end;

procedure TsgcTraderBroker_OKX.DoSocketPush(const aChannel, aRaw: string);
begin
  PushInbound(aChannel, Clock.LocalNow, aRaw,
    (aChannel = CS_SGCTRADER_OKX_CH_PRIVATE) or
    (aChannel = CS_SGCTRADER_OKX_CH_PRIVATE_CONN));
end;

procedure TsgcTraderBroker_OKX.DoConnectPublic;
begin
  DoConnect(oepPublic);
  DoConnect(oepBusiness);
end;

procedure TsgcTraderBroker_OKX.DoConnectPrivate;
begin
  // ... the component logs in after the connect, the login answer
  // ... subscribes the private channels (DoHandlePrivate)
  DoConnect(oepPrivate);
end;

procedure TsgcTraderBroker_OKX.DoDisconnect;
var
  vEndpoint: TsgcTraderOKXEndpoint;
begin
  for vEndpoint := High(TsgcTraderOKXEndpoint)
    downto Low(TsgcTraderOKXEndpoint) do
  begin
    DoRetire(vEndpoint);
    FUp[vEndpoint] := False;
    // ... a new connection holds nothing: every channel is sent again
    DoResetSent(vEndpoint);
  end;
  FLoggedIn := False;
  FPrivateReady := False;
  FPrivateAcks := [];
end;

procedure TsgcTraderBroker_OKX.DoResetSent(aEndpoint: TsgcTraderOKXEndpoint);
var
  vKeys: TArray<string>;
  vEntry: TStreamEntry;
  i: Integer;
begin
  FDropped[aEndpoint].Clear;
  vKeys := FStreams.Keys.ToArray;
  for i := 0 to High(vKeys) do
  begin
    vEntry := FStreams[vKeys[i]];
    if vEntry.Endpoint <> aEndpoint then
      Continue;
    vEntry.Sent := False;
    vEntry.AwaitSnapshot := False;
    FStreams[vKeys[i]] := vEntry;
  end;
end;

procedure TsgcTraderBroker_OKX.DoFlush(aEndpoint: TsgcTraderOKXEndpoint);
var
  vKeys, vSend: TArray<string>;
  vEntry: TStreamEntry;
  vWS: TsgcWS_API_OKX;
  i: Integer;
begin
  // ... a channel queued while there is no connection waits for the next up
  if not FUp[aEndpoint] or (FSinks[aEndpoint] = nil) then
    Exit;
  vWS := FSinks[aEndpoint].FWS;
  // ... the unsubscribes first: a resync drops a channel and takes it again
  if FDropped[aEndpoint].Count > 0 then
  begin
    try
      vWS.BeginBatch;
      try
        for i := 0 to FDropped[aEndpoint].Count - 1 do
          vWS.UnSubscribeChannels([FDropped[aEndpoint][i].Channel],
            FDropped[aEndpoint][i].InstId);
      finally
        vWS.EndBatch;
      end;
    except
      on E: Exception do
        ReportMessage(bekError, '', 'OKX unsubscribe: ' + E.Message);
    end;
    FDropped[aEndpoint].Clear;
  end;
  vKeys := FStreams.Keys.ToArray;
  TArray.Sort<string>(vKeys);
  vSend := nil;
  for i := 0 to High(vKeys) do
  begin
    vEntry := FStreams[vKeys[i]];
    if (vEntry.Endpoint = aEndpoint) and not vEntry.Sent then
      vSend := vSend + [vKeys[i]];
  end;
  if Length(vSend) = 0 then
    Exit;
  try
    vWS.BeginBatch;
    try
      for i := 0 to High(vSend) do
      begin
        vEntry := FStreams[vSend[i]];
        vWS.SubscribeChannels([vEntry.Channel], vEntry.InstId);
      end;
    finally
      vWS.EndBatch;
    end;
  except
    on E: Exception do
    begin
      // ... Sent stays False: the next tick tries again
      ReportMessage(bekError, '', 'OKX subscribe: ' + E.Message);
      Exit;
    end;
  end;
  for i := 0 to High(vSend) do
  begin
    vEntry := FStreams[vSend[i]];
    vEntry.Sent := True;
    FStreams[vSend[i]] := vEntry;
  end;
end;

procedure TsgcTraderBroker_OKX.DoTick;
var
  vEndpoint: TsgcTraderOKXEndpoint;
begin
  inherited;
  // ... a stopped sink is freed once its stop has completed
  FRetired.Sweep(Clock.LocalNow);
  // ... every channel queued since the last tick leaves in one frame
  for vEndpoint := Low(TsgcTraderOKXEndpoint) to High(TsgcTraderOKXEndpoint) do
    DoFlush(vEndpoint);
end;

procedure TsgcTraderBroker_OKX.DoSubscribe(const aSymbol: string;
aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vInstrument: TsgcTraderInstrument;
  vStream: TsgcTraderStream;
  vEntry: TStreamEntry;
  vChannels: TArray<string>;
  vKey: string;
  i: Integer;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) or
    (vInstrument.NativeSymbol = '') then
    raise EsgcTraderBroker.Create('unknown instrument ' + aSymbol);
  for vStream := Low(TsgcTraderStream) to High(TsgcTraderStream) do
  begin
    if not(vStream in aStreams) then
      Continue;
    vChannels := sgcTraderOKXStreamChannels(vInstrument.Kind, vStream,
      aInterval);
    for i := 0 to High(vChannels) do
    begin
      vKey := vChannels[i] + '|' + vInstrument.NativeSymbol;
      if FStreams.ContainsKey(vKey) then
        Continue;
      // ... queued: an unsubscribe still queued for it leaves first, so a
      // ... book taken again gets a new snapshot
      vEntry := Default (TStreamEntry);
      vEntry.Symbol := aSymbol;
      vEntry.Stream := vStream;
      vEntry.Channel := vChannels[i];
      vEntry.InstId := vInstrument.NativeSymbol;
      vEntry.Endpoint := sgcTraderOKXChannelEndpoint(vChannels[i]);
      FStreams.Add(vKey, vEntry);
    end;
  end;
end;

procedure TsgcTraderBroker_OKX.DoUnsubscribe(const aSymbol: string;
aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vInstrument: TsgcTraderInstrument;
  vStream: TsgcTraderStream;
  vEntry: TStreamEntry;
  vChannels: TArray<string>;
  vKey: string;
  i: Integer;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) then
    Exit;
  for vStream := Low(TsgcTraderStream) to High(TsgcTraderStream) do
  begin
    if not(vStream in aStreams) then
      Continue;
    vChannels := sgcTraderOKXStreamChannels(vInstrument.Kind, vStream,
      aInterval);
    for i := 0 to High(vChannels) do
    begin
      vKey := vChannels[i] + '|' + vInstrument.NativeSymbol;
      if not FStreams.TryGetValue(vKey, vEntry) then
        Continue;
      FStreams.Remove(vKey);
      // ... a channel never sent just leaves the queue
      if vEntry.Sent then
        FDropped[vEntry.Endpoint].Add(vEntry);
    end;
  end;
end;

procedure TsgcTraderBroker_OKX.DoResyncBook(const aSymbol: string);
var
  vInstrument: TsgcTraderInstrument;
  vEntry: TStreamEntry;
  vKey: string;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) then
    Exit;
  vKey := CS_OKX_CH_BOOKS + '|' + vInstrument.NativeSymbol;
  // ... unsubscribed meanwhile, or a resync already waits for its snapshot
  if not FStreams.TryGetValue(vKey, vEntry) or vEntry.AwaitSnapshot then
    Exit;
  vEntry.AwaitSnapshot := True;
  if vEntry.Sent then
  begin
    // ... the next frame drops the channel and takes it again: OKX answers
    // ... with a new snapshot on the stream
    FDropped[vEntry.Endpoint].Add(vEntry);
    vEntry.Sent := False;
  end;
  FStreams[vKey] := vEntry;
end;

procedure TsgcTraderBroker_OKX.DoSnapshotArrived(const aInstId: string);
var
  vEntry: TStreamEntry;
  vKey: string;
begin
  vKey := CS_OKX_CH_BOOKS + '|' + aInstId;
  if FStreams.TryGetValue(vKey, vEntry) and vEntry.AwaitSnapshot then
  begin
    vEntry.AwaitSnapshot := False;
    FStreams[vKey] := vEntry;
  end;
end;

function TsgcTraderBroker_OKX.DoSequencePolicy(const aSymbol: string)
  : TsgcTraderBookSeqPolicy;
begin
  Result := bspOKX;
end;

function TsgcTraderBroker_OKX.DoMarketOf(const aRoute: TsgcTraderOKXRoute;
out aMarket: TsgcTraderOKXMarket): Boolean;
var
  vInstrument: TsgcTraderInstrument;
  vInstId: string;
  vKind: TsgcTraderMarketKind;
  i: Integer;
begin
  for i := 0 to FMarkets.Count - 1 do
  begin
    if aRoute.InstIdIs(FMarkets.List[i].InstId) then
    begin
      aMarket := FMarkets.List[i];
      Exit(True);
    end;
  end;
  // ... first message of an instrument: one registry lookup
  vInstId := aRoute.InstId;
  if EndsStr('-SWAP', vInstId) then
    vKind := tmkLinearPerp
  else
    vKind := tmkSpot;
  Result := (vInstId <> '') and Instruments.TryGetByNative(BrokerId, vKind,
    vInstId, vInstrument) and aMarket.Init(vInstrument);
  if Result then
    FMarkets.Add(aMarket);
end;

procedure TsgcTraderBroker_OKX.DoHandleMarketData
  (aEndpoint: TsgcTraderOKXEndpoint; const aRaw: string);
var
  vRoute: TsgcTraderOKXRoute;
  vMarket: TsgcTraderOKXMarket;
  vTicker: TsgcTraderTicker;
  vFunding: TsgcTraderFunding;
  vInterval: TsgcTraderInterval;
  vCount, i: Integer;
begin
  if not sgcTraderOKXRoute(aRaw, vRoute) then
  begin
    ReportMessage(bekError, '', 'OKX ' + CS_ENDPOINT_NAME[aEndpoint] +
      ': malformed message ' + Copy(aRaw, 1, 200));
    Exit;
  end;
  case vRoute.Kind of
    omkPush:
      case vRoute.Channel of
        ocBooks:
          if DoMarketOf(vRoute, vMarket) and sgcTraderOKXParseBooks(aRaw,
            vMarket, FBook) then
          begin
            if FBook.Time > 0 then
              NotifyPublicMessage(FBook.Time);
            if FBook.IsSnapshot then
              DoSnapshotArrived(vMarket.InstId);
            ApplyBookDelta(vMarket.Symbol,
              Slice(PsgcTraderOKXLevels(FBook.Bids)^, FBook.BidCount),
              Slice(PsgcTraderOKXLevels(FBook.Asks)^, FBook.AskCount),
              FBook.SeqInfo);
          end;
        ocTrades:
          if DoMarketOf(vRoute, vMarket) and sgcTraderOKXParseTrades(aRaw,
            vMarket, FTrades, vCount) then
            for i := 0 to vCount - 1 do
              ApplyTrade(FTrades[i]);
        ocTickers:
          if DoMarketOf(vRoute, vMarket) then
          begin
            if not TryGetTicker(vMarket.Symbol, vTicker) then
              vTicker := Default (TsgcTraderTicker);
            vTicker.Symbol := vMarket.Symbol;
            if sgcTraderOKXParseTicker(aRaw, vMarket, vTicker) then
              ApplyTicker(vTicker);
          end;
        ocCandle:
          if DoMarketOf(vRoute, vMarket) and sgcTraderOKXTryBarToInterval
            (vRoute.CandleBar, vInterval) and sgcTraderOKXParseCandles(aRaw,
            vMarket, FCandles, vCount) then
            for i := 0 to vCount - 1 do
              ApplyCandle(vMarket.Symbol, vInterval, FCandles[i]);
        ocMarkPrice, ocFundingRate:
          if DoMarketOf(vRoute, vMarket) then
          begin
            // ... each channel sets its own fields of the stored funding
            if not TryGetFunding(vMarket.Symbol, vFunding) then
              vFunding := Default (TsgcTraderFunding);
            vFunding.Symbol := vMarket.Symbol;
            if ((vRoute.Channel = ocMarkPrice) and
              sgcTraderOKXParseMarkPrice(aRaw, vMarket, vFunding)) or
              ((vRoute.Channel = ocFundingRate) and
              sgcTraderOKXParseFundingRate(aRaw, vMarket, vFunding)) then
              ApplyFunding(vFunding);
          end;
      end;
    omkError:
      ReportMessage(bekError, '', 'OKX ' + CS_ENDPOINT_NAME[aEndpoint] + ': ' +
        Copy(aRaw, 1, 300));
    omkNotice:
      ReportMessage(bekInfo, '', 'OKX ' + CS_ENDPOINT_NAME[aEndpoint] +
        ' notice: ' + Copy(aRaw, 1, 300));
  end;
end;

procedure TsgcTraderBroker_OKX.DoHandleConn(aEndpoint: TsgcTraderOKXEndpoint;
const aRaw: string);
begin
  if aRaw = CS_SGCTRADER_OKX_CONN_UP then
  begin
    FUp[aEndpoint] := True;
    // ... the session line of the hub follows; this one tells which
    // ... endpoint came up
    sgcTraderLog.Info('OKX', 'OKX %s: connected',
      [CS_ENDPOINT_NAME[aEndpoint]]);
    if aEndpoint = oepPublic then
      NotifyPublicConnected;
    // ... every channel of the endpoint, in one frame
    DoFlush(aEndpoint);
  end
  else if aRaw = CS_SGCTRADER_OKX_CONN_DOWN then
  begin
    FUp[aEndpoint] := False;
    DoResetSent(aEndpoint);
    if aEndpoint = oepPublic then
    begin
      sgcTraderLog.Info('OKX', 'OKX public endpoint: disconnected');
      // ... resets the books, the resubscribe of the next up resyncs them
      NotifyPublicDisconnected;
    end
    else
      // ... the books are on /ws/v5/public: they stay valid
      ReportMessage(bekInfo, '', 'OKX business endpoint: disconnected');
  end
  else if StartsStr(CS_SGCTRADER_OKX_CONN_CLOSED, aRaw) then
    sgcTraderLog.Info('OKX', 'the venue closed the connection, ' + Copy(aRaw,
      Length(CS_SGCTRADER_OKX_CONN_CLOSED) + 1, MaxInt))
  else if StartsStr(CS_SGCTRADER_OKX_CONN_ERROR, aRaw) then
    ReportMessage(bekError, '', 'OKX ' + CS_ENDPOINT_NAME[aEndpoint] + ': ' +
      Copy(aRaw, Length(CS_SGCTRADER_OKX_CONN_ERROR) + 1, MaxInt));
end;

procedure TsgcTraderBroker_OKX.DoHandleMessage(const aChannel, aRaw: string;
aRecvMs: Int64);
begin
  if aChannel = CS_SGCTRADER_OKX_CH_PUBLIC then
    DoHandleMarketData(oepPublic, aRaw)
  else if aChannel = CS_SGCTRADER_OKX_CH_BUSINESS then
    DoHandleMarketData(oepBusiness, aRaw)
  else if aChannel = CS_SGCTRADER_OKX_CH_PUBLIC_CONN then
    DoHandleConn(oepPublic, aRaw)
  else if aChannel = CS_SGCTRADER_OKX_CH_BUSINESS_CONN then
    DoHandleConn(oepBusiness, aRaw)
  else if aChannel = CS_SGCTRADER_OKX_CH_PRIVATE then
    DoHandlePrivate(aRaw)
  else if aChannel = CS_SGCTRADER_OKX_CH_PRIVATE_CONN then
    DoHandlePrivateConn(aRaw);
end;

function TsgcTraderBroker_OKX.DoCreateRestClient: TObject;
var
  vClient: TsgcHTTP_API_OKX;
begin
  vClient := TsgcHTTP_API_OKX.Create(nil);
  try
    // SChannel as the WebSocket clients: the app ships no OpenSSL libraries
    vClient.TLSOptions.IOHandler := iohSChannel;
    sgcTraderSetRestTimeouts(vClient);
    FCredLock.Enter;
    try
      vClient.OKXOptions.ApiKey := FApiKey;
      vClient.OKXOptions.ApiSecret := FApiSecret;
      vClient.OKXOptions.Passphrase := FPassphrase;
    finally
      FCredLock.Leave;
    end;
    // ... demo trading: the x-simulated-trading header on every request
    vClient.OKXOptions.Demo := FTestNet;
  except
    vClient.Free;
    raise;
  end;
  Result := vClient;
end;

procedure TsgcTraderBroker_OKX.DoLoadInstruments;
begin
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoCost(CS_SGCTRADER_OKX_BUCKET_INSTRUMENTS, 2)],
    procedure(aClient: TObject)
    var
      vSkipped: TsgcTraderOKXSkipped;
      vSpot, vSwap, vInfo: TArray<TsgcTraderOKXInstrumentInfo>;
      vList: TArray<TsgcTraderInstrument>;
      vText: string;
      i: Integer;
    begin
      vSkipped := Default (TsgcTraderOKXSkipped);
      vSpot := sgcTraderOKXParseInstruments(DoFetch(aClient,
        'GET ' + CS_OKX_PATH_INSTRUMENTS + '?instType=SPOT',
        CS_OKX_PATH_INSTRUMENTS, 'instType=SPOT'), BrokerId, vSkipped);
      vSwap := sgcTraderOKXParseInstruments(DoFetch(aClient,
        'GET ' + CS_OKX_PATH_INSTRUMENTS + '?instType=SWAP',
        CS_OKX_PATH_INSTRUMENTS, 'instType=SWAP'), BrokerId, vSkipped);
      vInfo := vSpot + vSwap;
      SetLength(vList, Length(vInfo));
      for i := 0 to High(vInfo) do
        vList[i] := vInfo[i].Instrument;
      vText := Format('OKX instruments: %d spot, %d swap, %d skipped',
        [Length(vSpot), Length(vSwap), vSkipped.Total]);
      PostCommand(procedure
        begin
          // ... the grids of the cached markets may have changed
          FMarkets.Clear;
          ApplyInstruments(vList);
          ReportMessage(bekInfo, '', vText);
        end);
    end, DoRestError('Load instruments', '')));
end;

procedure TsgcTraderBroker_OKX.DoRequestCandles(const aSymbol: string;
aInterval: TsgcTraderInterval; aEndTime: Int64; aCount: Integer);
var
  vInstrument: TsgcTraderInstrument;
  vMarket: TsgcTraderOKXMarket;
begin
  if aCount <= 0 then
    Exit;
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) or
    not vMarket.Init(vInstrument) then
  begin
    ReportMessage(bekError, aSymbol, 'Candles: unknown instrument');
    Exit;
  end;
  DoCandlePage(aSymbol, vMarket, aInterval, aEndTime, aCount);
end;

procedure TsgcTraderBroker_OKX.DoCandlePage(const aSymbol: string;
const aMarket: TsgcTraderOKXMarket; aInterval: TsgcTraderInterval;
aEndTime: Int64; aRemaining: Integer);
var
  vSymbol, vKey, vPath, vQuery, vBar, vBucket, vAfter: string;
  vMarket: TsgcTraderOKXMarket;
  vLimit: Integer;
begin
  vSymbol := aSymbol;
  vMarket := aMarket;
  vBar := sgcTraderOKXBarName(aInterval);
  vAfter := '';
  if aEndTime > 0 then
  begin
    // ... older bars; after returns the records earlier than that time, so
    // ... the bar that opens at aEndTime is included
    vPath := CS_OKX_PATH_HISTORY;
    vBucket := CS_SGCTRADER_OKX_BUCKET_HISTORY;
    vLimit := CS_SGCTRADER_OKX_HISTORY_LIMIT;
    vAfter := IntToStr(aEndTime + 1);
  end
  else
  begin
    // ... the newest bars, the live one included
    vPath := CS_OKX_PATH_CANDLES;
    vBucket := CS_SGCTRADER_OKX_BUCKET_CANDLES;
    vLimit := CS_SGCTRADER_OKX_CANDLES_LIMIT;
  end;
  if vLimit > aRemaining then
    vLimit := aRemaining;
  vKey := 'GET ' + vPath + '?';
  if vAfter <> '' then
    vKey := vKey + 'after=' + vAfter + '&';
  vKey := vKey + 'bar=' + vBar + '&instId=' + vMarket.InstId + '&limit=' +
    IntToStr(vLimit);
  vQuery := 'instId=' + vMarket.InstId + '&bar=' + vBar + '&limit=' +
    IntToStr(vLimit);
  if vAfter <> '' then
    vQuery := vQuery + '&after=' + vAfter;
  EnqueueRest(TsgcTraderRestJob.Create([DoCost(vBucket)],
    procedure(aClient: TObject)
    var
      vCandles: TArray<TsgcTraderCandle>;
      vCount: Integer;
    begin
      vCandles := nil;
      if not sgcTraderOKXParseCandles(DoFetch(aClient, vKey, vPath, vQuery),
        vMarket, vCandles, vCount) then
        raise EsgcTraderBroker.Create('malformed answer');
      SetLength(vCandles, vCount);
      if vCount > 0 then
        PostCommand(procedure
          begin
            ApplyCandleHistory(vSymbol, aInterval, vCandles);
          end);
      // ... a full page and more wanted: the page before the oldest bar
      if (vCount = vLimit) and (aRemaining > vLimit) then
        DoCandlePage(vSymbol, vMarket, aInterval, vCandles[0].OpenTime - 1,
          aRemaining - vLimit);
    end, DoRestError('Candles', aSymbol)));
end;

{ request bodies and answers }

function DoOKXErrorText(const aError: TsgcTraderOKXError): string;
begin
  if aError.SCode <> 0 then
    Result := 'OKX ' + IntToStr(aError.SCode) + ' ' + aError.SMsg
  else
    Result := 'OKX ' + IntToStr(aError.Code) + ' ' + aError.Msg;
end;

function sgcTraderOKXMarginModeName(aMode: TsgcTraderMarginMode): string;
begin
  if aMode = tmmIsolated then
    Result := 'isolated'
  else
    Result := 'cross';
end;

function sgcTraderOKXOrderBody(const aOrder: TsgcTraderOrder;
const aInstrument: TsgcTraderInstrument;
aMarginMode: TsgcTraderMarginMode): string;
var
  vType, vMode, vSize: string;
begin
  if aInstrument.NativeSymbol = '' then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aOrder.Symbol);
  // ... the id goes to OKX as it is: an id OKX would change could not be
  // ... matched on the orders channel
  if (aOrder.ClientOrderId = '') or
    (sgcTraderOKXToClientOrderId(aOrder.ClientOrderId) <> aOrder.ClientOrderId)
  then
    raise EsgcTraderBroker.Create('client order id ' + aOrder.ClientOrderId +
      ' is not valid at OKX (1 to 32 letters and digits)');
  case aOrder.OrderType of
    totMarket:
      vType := 'market';
    totLimit:
      case aOrder.TimeInForce of
        ttfIOC:
          vType := 'ioc';
        ttfFOK:
          vType := 'fok';
        ttfPostOnly:
          vType := 'post_only';
      else
        vType := 'limit';
      end;
  else
    raise EsgcTraderBroker.Create('OKX: stop and take profit orders are not ' +
      'supported (they need the algo order endpoint)');
  end;
  if (vType <> 'market') and (aOrder.Price.Sign <= 0) then
    raise EsgcTraderBroker.Create('a limit order needs a price');
  if not sgcTraderOKXQtyToSize(aInstrument, aOrder.Qty, vSize) then
    raise EsgcTraderBroker.Create('quantity ' + aOrder.Qty.ToString +
      ' is not a positive multiple of the lot step of ' + aOrder.Symbol);
  if aInstrument.Kind = tmkSpot then
  begin
    if aOrder.ReduceOnly then
      raise EsgcTraderBroker.Create('reduce only is not available on spot');
    vMode := 'cash';
  end
  else
    vMode := sgcTraderOKXMarginModeName(aMarginMode);
  Result := '{"instId":"' + aInstrument.NativeSymbol + '","tdMode":"' + vMode +
    '","clOrdId":"' + aOrder.ClientOrderId + '","side":"';
  if aOrder.Side = tsBuy then
    Result := Result + 'buy'
  else
    Result := Result + 'sell';
  Result := Result + '","ordType":"' + vType + '"';
  if vType <> 'market' then
    Result := Result + ',"px":"' + aOrder.Price.ToString + '"';
  Result := Result + ',"sz":"' + vSize + '"';
  // ... a SPOT market buy is sized in the quote currency by default
  if (aInstrument.Kind = tmkSpot) and (vType = 'market') then
    Result := Result + ',"tgtCcy":"base_ccy"';
  if aOrder.ReduceOnly then
    Result := Result + ',"reduceOnly":true';
  Result := Result + '}';
end;

function sgcTraderOKXAmendBody(const aOrder: TsgcTraderOrder;
const aInstrument: TsgcTraderInstrument;
const aNewPrice, aNewQty: TsgcTraderDecimal; const aOrdId: string = ''): string;
var
  vSize: string;
begin
  if aNewQty.IsZero and aNewPrice.IsZero then
    raise EsgcTraderBroker.Create('nothing to amend');
  // ... aOrdId: the order placed by a triggered algo order
  if aOrdId <> '' then
    Result := '{"instId":"' + aInstrument.NativeSymbol + '","ordId":"' +
      aOrdId + '"'
  else
    Result := '{"instId":"' + aInstrument.NativeSymbol + '","clOrdId":"' +
      aOrder.ClientOrderId + '"';
  if not aNewQty.IsZero then
  begin
    // ... newSz is the total size after the amend
    if not sgcTraderOKXQtyToSize(aInstrument, aNewQty, vSize) then
      raise EsgcTraderBroker.Create('quantity ' + aNewQty.ToString +
        ' is not a positive multiple of the lot step of ' + aOrder.Symbol);
    Result := Result + ',"newSz":"' + vSize + '"';
  end;
  if not aNewPrice.IsZero then
    Result := Result + ',"newPx":"' + aNewPrice.ToString + '"';
  Result := Result + '}';
end;

function sgcTraderOKXCancelBody(const aInstId, aClientOrderId: string;
const aOrdId: string = ''): string;
begin
  if aOrdId <> '' then
    Result := '{"instId":"' + aInstId + '","ordId":"' + aOrdId + '"}'
  else
    Result := '{"instId":"' + aInstId + '","clOrdId":"' + aClientOrderId + '"}';
end;

function sgcTraderOKXCancelBatchBody(const aInstId: string;
const aClientOrderIds: array of string): string;
var
  i: Integer;
begin
  Result := '[';
  for i := 0 to High(aClientOrderIds) do
  begin
    if i > 0 then
      Result := Result + ',';
    Result := Result + sgcTraderOKXCancelBody(aInstId, aClientOrderIds[i]);
  end;
  Result := Result + ']';
end;

function sgcTraderOKXLeverageBody(const aInstId: string; aLeverage: Integer;
aMarginMode: TsgcTraderMarginMode): string;
begin
  Result := '{"instId":"' + aInstId + '","lever":"' + IntToStr(aLeverage) +
    '","mgnMode":"' + sgcTraderOKXMarginModeName(aMarginMode) + '"}';
end;

function sgcTraderOKXIsAlgoOrder(aType: TsgcTraderOrderType): Boolean;
begin
  Result := aType in [totStopMarket, totStopLimit, totTakeProfitMarket,
    totTakeProfitLimit];
end;

function DoAlgoLeg(aType: TsgcTraderOrderType): string;
begin
  if aType in [totStopMarket, totStopLimit] then
    Result := 'sl'
  else
    Result := 'tp';
end;

function sgcTraderOKXAlgoOrderBody(const aOrder: TsgcTraderOrder;
const aInstrument: TsgcTraderInstrument;
aMarginMode: TsgcTraderMarginMode): string;
var
  vLeg, vMode, vSize, vPx: string;
  vMarket: Boolean;
begin
  if aInstrument.NativeSymbol = '' then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aOrder.Symbol);
  if not sgcTraderOKXIsAlgoOrder(aOrder.OrderType) then
    raise EsgcTraderBroker.Create('not a stop or take profit order');
  // ... algoClOrdId: up to 32 letters and digits, as the clOrdId
  if (aOrder.ClientOrderId = '') or
    (sgcTraderOKXToClientOrderId(aOrder.ClientOrderId) <> aOrder.ClientOrderId)
  then
    raise EsgcTraderBroker.Create('client order id ' + aOrder.ClientOrderId +
      ' is not valid at OKX (1 to 32 letters and digits)');
  if aOrder.StopPrice.Sign <= 0 then
    raise EsgcTraderBroker.Create('a stop or take profit order needs a ' +
      'trigger price');
  vMarket := aOrder.OrderType in [totStopMarket, totTakeProfitMarket];
  if vMarket then
    vPx := '-1'
  else
  begin
    if aOrder.Price.Sign <= 0 then
      raise EsgcTraderBroker.Create('a stop or take profit limit order ' +
        'needs a price');
    // ... a conditional order takes no time in force
    if aOrder.TimeInForce <> ttfGTC then
      raise EsgcTraderBroker.Create('OKX stop and take profit limit orders ' +
        'are GTC only');
    vPx := aOrder.Price.ToString;
  end;
  if not sgcTraderOKXQtyToSize(aInstrument, aOrder.Qty, vSize) then
    raise EsgcTraderBroker.Create('quantity ' + aOrder.Qty.ToString +
      ' is not a positive multiple of the lot step of ' + aOrder.Symbol);
  if aInstrument.Kind = tmkSpot then
  begin
    if aOrder.ReduceOnly then
      raise EsgcTraderBroker.Create('reduce only is not available on spot');
    vMode := 'cash';
  end
  else
    vMode := sgcTraderOKXMarginModeName(aMarginMode);
  vLeg := DoAlgoLeg(aOrder.OrderType);
  Result := '{"instId":"' + aInstrument.NativeSymbol + '","tdMode":"' + vMode +
    '","algoClOrdId":"' + aOrder.ClientOrderId + '","side":"';
  if aOrder.Side = tsBuy then
    Result := Result + 'buy'
  else
    Result := Result + 'sell';
  Result := Result + '","ordType":"conditional","sz":"' + vSize + '","' + vLeg +
    'TriggerPx":"' + aOrder.StopPrice.ToString + '","' + vLeg + 'OrdPx":"' + vPx
    + '","' + vLeg + 'TriggerPxType":"last"';
  // ... a SPOT market buy is sized in the quote currency by default
  if (aInstrument.Kind = tmkSpot) and vMarket then
    Result := Result + ',"tgtCcy":"base_ccy"';
  if aOrder.ReduceOnly then
    Result := Result + ',"reduceOnly":true';
  Result := Result + '}';
end;

function sgcTraderOKXAlgoAmendBody(const aOrder: TsgcTraderOrder;
const aInstrument: TsgcTraderInstrument;
const aNewPrice, aNewQty: TsgcTraderDecimal): string;
var
  vLeg, vSize: string;
begin
  if aNewQty.IsZero and aNewPrice.IsZero then
    raise EsgcTraderBroker.Create('nothing to amend');
  vLeg := DoAlgoLeg(aOrder.OrderType);
  Result := '{"instId":"' + aInstrument.NativeSymbol + '","algoClOrdId":"' +
    aOrder.ClientOrderId + '"';
  if not aNewQty.IsZero then
  begin
    if not sgcTraderOKXQtyToSize(aInstrument, aNewQty, vSize) then
      raise EsgcTraderBroker.Create('quantity ' + aNewQty.ToString +
        ' is not a positive multiple of the lot step of ' + aOrder.Symbol);
    Result := Result + ',"newSz":"' + vSize + '"';
  end;
  if not aNewPrice.IsZero then
  begin
    if aOrder.OrderType in [totStopMarket, totTakeProfitMarket] then
      raise EsgcTraderBroker.Create('a stop or take profit market order has ' +
        'no order price to amend');
    // ... the order price goes with the trigger it keeps and its type
    Result := Result + ',"new' + UpperCase(Copy(vLeg, 1, 1)) + Copy(vLeg, 2, 1)
      + 'TriggerPx":"' + aOrder.StopPrice.ToString + '","new' +
      UpperCase(Copy(vLeg, 1, 1)) + Copy(vLeg, 2, 1) + 'OrdPx":"' +
      aNewPrice.ToString + '","new' + UpperCase(Copy(vLeg, 1, 1)) +
      Copy(vLeg, 2, 1) + 'TriggerPxType":"last"';
  end;
  Result := Result + '}';
end;

function sgcTraderOKXAlgoCancelBody(const aInstId, aClientOrderId
  : string): string;
begin
  Result := '[{"instId":"' + aInstId + '","algoClOrdId":"' +
    aClientOrderId + '"}]';
end;

function DoDataArray(const aRoot: TJSONValue): TJSONArray;
var
  oData: TJSONValue;
begin
  Result := nil;
  if aRoot is TJSONObject then
  begin
    oData := TJSONObject(aRoot).GetValue('data');
    if oData is TJSONArray then
      Result := TJSONArray(oData);
  end;
end;

function sgcTraderOKXParseBatchAnswer(const aBody: string;
out aItems: TArray<TsgcTraderOKXBatchItem>): Boolean;
var
  oRoot: TJSONValue;
  oData: TJSONArray;
  vItem: TsgcTraderOKXBatchItem;
  i: Integer;
begin
  aItems := nil;
  oRoot := TJSONObject.ParseJSONValue(aBody);
  try
    oData := DoDataArray(oRoot);
    Result := oData <> nil;
    if not Result then
      Exit;
    for i := 0 to oData.Count - 1 do
    begin
      vItem.ClOrdId := oData.Items[i].GetValue<string>('clOrdId', '');
      vItem.SCode := StrToIntDef(oData.Items[i].GetValue<string>('sCode',
        '0'), -1);
      vItem.SMsg := oData.Items[i].GetValue<string>('sMsg', '');
      aItems := aItems + [vItem];
    end;
  finally
    oRoot.Free;
  end;
end;

function sgcTraderOKXParseLeverage(const aBody: string;
out aLeverage: Integer): Boolean;
var
  oRoot: TJSONValue;
  oData: TJSONArray;
begin
  aLeverage := 0;
  oRoot := TJSONObject.ParseJSONValue(aBody);
  try
    oData := DoDataArray(oRoot);
    if (oData <> nil) and (oData.Count > 0) then
      aLeverage := StrToIntDef(oData.Items[0].GetValue<string>('lever', ''), 0);
    Result := aLeverage > 0;
  finally
    oRoot.Free;
  end;
end;

{ TsgcTraderBroker_OKX, private half }

function TsgcTraderBroker_OKX.SupportedOrderKinds: TsgcTraderOrderKinds;
begin
  Result := [tokMarket, tokLimit, tokLimitMaker, tokStopMarket, tokStopLimit,
    tokTakeProfitMarket, tokTakeProfitLimit];
end;

procedure TsgcTraderBroker_OKX.SetCredentials(const aApiKey, aApiSecret,
  aPassphrase: string);
begin
  FCredLock.Enter;
  try
    FApiKey := aApiKey;
    FApiSecret := aApiSecret;
    FPassphrase := aPassphrase;
  finally
    FCredLock.Leave;
  end;
  HasCredentials := (aApiKey <> '') and (aApiSecret <> '') and
    (aPassphrase <> '');
end;

function TsgcTraderBroker_OKX.DoVenueError(E: Exception;
out aError: TsgcTraderOKXError): Boolean;
begin
  aError := Default (TsgcTraderOKXError);
  try
    Result := (E is EsgcTraderBrokerHttp) and
      sgcTraderOKXParseError(EsgcTraderBrokerHttp(E).Body, aError);
  except
    // ... not an OKX envelope
    Result := False;
  end;
end;

function TsgcTraderBroker_OKX.DoIsDefinite(E: Exception): Boolean;
begin
  // ... an HTTP answer refused the request; a timeout, a socket error or a
  // ... server error leaves its outcome unknown
  Result := (E is EsgcTraderBrokerHttp) and
    (EsgcTraderBrokerHttp(E).Status >= 400) and
    (EsgcTraderBrokerHttp(E).Status < 500);
end;

procedure TsgcTraderBroker_OKX.DoPenalize(E: Exception);
begin
  if E is EsgcTraderBrokerHttp then
    PenalizeHttp(EsgcTraderBrokerHttp(E).Status, EsgcTraderBrokerHttp(E)
      .RetryAfterMs);
end;

procedure TsgcTraderBroker_OKX.DoOrderError(const aClientOrderId,
  aSymbol: string; E: Exception);
var
  vId, vReason: string;
begin
  DoPenalize(E);
  vId := aClientOrderId;
  vReason := DoErrorText(E);
  if not DoIsDefinite(E) then
  begin
    // ... never resent: the order timeout queries it by clOrdId
    ReportMessage(bekInfo, aSymbol, 'Order ' + vId + ': send status unknown (' +
      vReason + '), it is queried after the order timeout');
    Exit;
  end;
  PostCommand(procedure
    begin
      ApplyOrderReject(vId, vReason);
    end);
end;

function TsgcTraderBroker_OKX.DoMarginModeOf(const aSymbol: string)
  : TsgcTraderMarginMode;
var
  vPosition: TsgcTraderPosition;
begin
  // ... an open position keeps its own mode: an order of the other mode
  // ... would open a second position
  for vPosition in Positions do
    if (vPosition.Symbol = aSymbol) and (vPosition.Qty.Sign <> 0) then
      Exit(vPosition.MarginMode);
  if not FMarginModes.TryGetValue(aSymbol, Result) then
    Result := tmmCross;
end;

procedure TsgcTraderBroker_OKX.DoHandlePrivateConn(const aRaw: string);
begin
  if aRaw = CS_SGCTRADER_OKX_CONN_UP then
  begin
    if FUp[oepPrivate] then
      Exit;
    FUp[oepPrivate] := True;
    FLoggedIn := False;
    FPrivateReady := False;
    FPrivateAcks := [];
    sgcTraderLog.Info('OKX', 'OKX private endpoint: connected, logging in');
    NotifyPrivateConnected;
  end
  else if aRaw = CS_SGCTRADER_OKX_CONN_DOWN then
  begin
    if FUp[oepPrivate] then
    begin
      FUp[oepPrivate] := False;
      NotifyPrivateDisconnected;
    end;
    FLoggedIn := False;
    FPrivateReady := False;
    FPrivateAcks := [];
    ReportMessage(bekInfo, '', 'OKX private endpoint: disconnected');
  end
  else if StartsStr(CS_SGCTRADER_OKX_CONN_CLOSED, aRaw) then
    sgcTraderLog.Info('OKX', 'the venue closed the connection, ' + Copy(aRaw,
      Length(CS_SGCTRADER_OKX_CONN_CLOSED) + 1, MaxInt))
  else if StartsStr(CS_SGCTRADER_OKX_CONN_ERROR, aRaw) then
    ReportMessage(bekError, '', 'OKX private endpoint: ' + Copy(aRaw,
      Length(CS_SGCTRADER_OKX_CONN_ERROR) + 1, MaxInt));
end;

{ a network loss: the socket closes under the client, which reports the
  disconnect and keeps its WatchDog enabled, so it reconnects by itself
  (Active := False would stop the WatchDog); the up item then logs in,
  resubscribes the private channels and the reconcile runs again }
function DoDropConnection(aClient: TsgcWebSocketClient): Boolean;
var
  oConnection: TsgcWSConnection;
begin
  oConnection := aClient.Connection;
  Result := oConnection is TsgcWSConnection_Base_Indy;
  if Result then
    TsgcWSConnection_Base_Indy(oConnection).DisconnectPeer(True);
end;

function TsgcTraderBroker_OKX.DoDropPrivate: Boolean;
begin
  // ... only a connected private side
  Result := FUp[oepPrivate];
  if not Result then
    Exit;
  if Offline then
  begin
    // ... no socket: the down item its OnDisconnect pushes
    DoSocketPush(CS_SGCTRADER_OKX_CH_PRIVATE_CONN, CS_SGCTRADER_OKX_CONN_DOWN);
    Exit;
  end;
  Result := (FSinks[oepPrivate] <> nil) and (FSinks[oepPrivate].FClient <> nil);
  if Result then
    Result := DoDropConnection(FSinks[oepPrivate].FClient);
end;

procedure TsgcTraderBroker_OKX.DoSubscribePrivate;
var
  vWS: TsgcWS_API_OKX;
begin
  FPrivateAcks := [];
  // ... a replay (Offline) has no connection: its records carry the answers
  if (FSinks[oepPrivate] = nil) or not FUp[oepPrivate] then
    Exit;
  vWS := FSinks[oepPrivate].FWS;
  try
    vWS.BeginBatch;
    try
      vWS.SubscribeOrders;
      vWS.SubscribeOrdersAlgo;
      vWS.SubscribePositions;
      vWS.SubscribeAccount;
    finally
      vWS.EndBatch;
    end;
  except
    on E: Exception do
      ReportMessage(bekError, '', 'OKX private subscribe: ' + E.Message);
  end;
end;

procedure TsgcTraderBroker_OKX.DoHandlePrivate(const aRaw: string);
var
  vRoute: TsgcTraderOKXRoute;
  vReply: TsgcTraderOKXEventReply;
  vUpdates: TArray<TsgcTraderOKXOrderUpdate>;
  vAlgos: TArray<TsgcTraderOKXAlgoUpdate>;
  vPositions: TArray<TsgcTraderOKXPosition>;
  vBalances: TArray<TsgcTraderBalance>;
  vChannel: TsgcTraderOKXChannel;
  vTime: Int64;
  vSkipped, i: Integer;
begin
  if not sgcTraderOKXRoute(aRaw, vRoute) then
  begin
    ReportMessage(bekError, '', 'OKX private endpoint: malformed message ' +
      Copy(aRaw, 1, 200));
    Exit;
  end;
  case vRoute.Kind of
    omkLogin:
      if sgcTraderOKXParseEventReply(aRaw, vReply) and (vReply.Code = 0) then
      begin
        FLoggedIn := True;
        NotifyAuthenticated;
        DoSubscribePrivate;
      end
      else
      begin
        NotifyAuthFailed('OKX login refused: ' + Copy(aRaw, 1, 200));
        DoRetire(oepPrivate);
      end;
    omkError:
      begin
        if not sgcTraderOKXParseEventReply(aRaw, vReply) then
          vReply := Default (TsgcTraderOKXEventReply);
        if not FLoggedIn then
        begin
          // ... 60009 login failed, 60024 wrong passphrase, ...
          NotifyAuthFailed('OKX login failed: ' + IntToStr(vReply.Code) + ' ' +
            vReply.Msg);
          DoRetire(oepPrivate);
        end
        else
          ReportMessage(bekError, '', 'OKX private endpoint: ' +
            Copy(aRaw, 1, 300));
      end;
    omkSubscribe:
      if sgcTraderOKXParseEventReply(aRaw, vReply) then
      begin
        vChannel := sgcTraderOKXToChannel(vReply.Channel);
        if vChannel in CS_OKX_PRIVATE_CHANNELS then
          Include(FPrivateAcks, vChannel);
        if FLoggedIn and not FPrivateReady and
          (CS_OKX_PRIVATE_CHANNELS <= FPrivateAcks) then
        begin
          FPrivateReady := True;
          NotifyPrivateReady;
        end;
      end;
    omkPush:
      case vRoute.Channel of
        ocOrders:
          if sgcTraderOKXParseOrders(aRaw, BrokerId, Instruments, vUpdates,
            vSkipped) then
          begin
            for i := 0 to High(vUpdates) do
            begin
              if vUpdates[i].UnknownType then
                Continue;
              if vUpdates[i].FromAlgo then
                DoMergeChild(vUpdates[i].Order);
              ApplyOrderUpdate(vUpdates[i].Order);
              // ... fillFee and fillFeeCcy as a cost; each tradeId once (the
              // ... push or the fills read by DoFetchFills)
              if vUpdates[i].HasFill then
                DoApplyFillOnce(vUpdates[i].Fill);
            end;
          end
          else
            ReportMessage(bekError, '', 'OKX orders: malformed message ' +
              Copy(aRaw, 1, 200));
        ocOrdersAlgo:
          if sgcTraderOKXParseAlgoOrders(aRaw, BrokerId, Instruments, vAlgos,
            vSkipped) then
          begin
            for i := 0 to High(vAlgos) do
              DoApplyAlgo(vAlgos[i], False, False);
          end
          else
            ReportMessage(bekError, '', 'OKX orders-algo: malformed message ' +
              Copy(aRaw, 1, 200));
        ocPositions:
          if sgcTraderOKXParsePositions(aRaw, BrokerId, Instruments, vPositions,
            vSkipped) then
          begin
            for i := 0 to High(vPositions) do
              if vPositions[i].Position.Symbol <> '' then
                ApplyPosition(vPositions[i].Position);
          end
          else
            ReportMessage(bekError, '', 'OKX positions: malformed message ' +
              Copy(aRaw, 1, 200));
        ocAccount:
          if sgcTraderOKXParseAccount(aRaw, vBalances, vTime) then
          begin
            for i := 0 to High(vBalances) do
              ApplyBalance(vBalances[i]);
          end
          else
            ReportMessage(bekError, '', 'OKX account: malformed message ' +
              Copy(aRaw, 1, 200));
      end;
    omkNotice:
      ReportMessage(bekInfo, '', 'OKX private endpoint notice: ' +
        Copy(aRaw, 1, 300));
  end;
end;

procedure TsgcTraderBroker_OKX.DoReconcile(aGeneration: Integer);
begin
  EnqueueRest(TsgcTraderRestJob.Create([DoCost(CS_SGCTRADER_OKX_BUCKET_TRADE,
    2), DoCost(CS_SGCTRADER_OKX_BUCKET_ACCOUNT, 2)], procedure(aClient: TObject)
    var
      vUpdates: TArray<TsgcTraderOKXOrderUpdate>;
      vAlgos: TArray<TsgcTraderOKXAlgoUpdate>;
      vRisk: TArray<TsgcTraderOKXPosition>;
      vPages: TArray<string>;
      vPageOrders: TArray<TsgcTraderOKXOrderUpdate>;
      vPageAlgos: TArray<TsgcTraderOKXAlgoUpdate>;
      vOrders: TArray<TsgcTraderOrder>;
      vPositions: TArray<TsgcTraderPosition>;
      vBalances: TArray<TsgcTraderBalance>;
      vTime: Int64;
      vSkipped, vUnknown, i, n: Integer;
    begin
      // ... every page of the open orders: an order on a page not read
      // ... would be treated as gone
      vPages := DoFetchPages(aClient, CS_OKX_PATH_PENDING, '', 'ordId',
        'pending orders');
      vUpdates := nil;
      for i := 0 to High(vPages) do
      begin
        if not sgcTraderOKXParseOrders(vPages[i], BrokerId, Instruments,
          vPageOrders, vSkipped) then
          raise EsgcTraderBroker.Create('malformed pending orders');
        vUpdates := vUpdates + vPageOrders;
      end;
      // ... the stop and take profit orders waiting for their trigger
      vPages := DoFetchPages(aClient, CS_OKX_PATH_ALGO_PENDING,
        'ordType=conditional', 'algoId', 'pending algo orders');
      vAlgos := nil;
      for i := 0 to High(vPages) do
      begin
        if not sgcTraderOKXParseAlgoOrders(vPages[i], BrokerId, Instruments,
          vPageAlgos, vSkipped) then
          raise EsgcTraderBroker.Create('malformed pending algo orders');
        vAlgos := vAlgos + vPageAlgos;
      end;
      if not sgcTraderOKXParsePositions(DoFetch(aClient,
        'GET ' + CS_OKX_PATH_POSITIONS, CS_OKX_PATH_POSITIONS, '', True),
        BrokerId, Instruments, vRisk, vSkipped) then
        raise EsgcTraderBroker.Create('malformed positions');
      if not sgcTraderOKXParseAccount(DoFetch(aClient,
        'GET ' + CS_OKX_PATH_BALANCE, CS_OKX_PATH_BALANCE, '', True), vBalances,
        vTime) then
        raise EsgcTraderBroker.Create('malformed balance');
      vUnknown := 0;
      SetLength(vOrders, Length(vUpdates));
      n := 0;
      for i := 0 to High(vUpdates) do
        if vUpdates[i].UnknownType then
          Inc(vUnknown)
        else
        begin
          vOrders[n] := vUpdates[i].Order;
          Inc(n);
        end;
      SetLength(vOrders, n + Length(vAlgos));
      for i := 0 to High(vAlgos) do
        if vAlgos[i].UnknownType or (vAlgos[i].Order.Status <> tosNew) then
          Inc(vUnknown)
        else
        begin
          vOrders[n] := vAlgos[i].Order;
          Inc(n);
        end;
      SetLength(vOrders, n);
      SetLength(vPositions, Length(vRisk));
      n := 0;
      for i := 0 to High(vRisk) do
      begin
        if (vRisk[i].PosSide = 'long') or (vRisk[i].PosSide = 'short') then
          raise EsgcTraderBroker.Create('the account is in long and short ' +
            'mode (' + vRisk[i].InstId + ' has posSide ' + vRisk[i].PosSide +
            '), only the net mode is supported');
        if (vRisk[i].Position.Symbol <> '') and (vRisk[i].Position.Qty.Sign <> 0)
        then
        begin
          vPositions[n] := vRisk[i].Position;
          Inc(n);
        end;
      end;
      SetLength(vPositions, n);
      if vUnknown > 0 then
        ReportMessage(bekInfo, '', 'Reconcile: ' + IntToStr(vUnknown) +
          ' open orders of a type sgcTrader does not handle are left out');
      PostCommand(procedure
        var
          j: Integer;
        begin
          // ... the orders of triggered algo orders keep their app order
          for j := 0 to High(vOrders) do
            DoMergeChild(vOrders[j]);
          CompleteReconcile(aGeneration, True, vOrders, vPositions, vBalances);
          // ... fills made while the private stream was down
          for j := 0 to High(vOrders) do
            DoCheckFills(vOrders[j]);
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

procedure TsgcTraderBroker_OKX.DoSendOrder(const aOrder: TsgcTraderOrder);
var
  vInstrument: TsgcTraderInstrument;
  vId, vSymbol, vKey, vBody: string;
begin
  if not Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aOrder.Symbol);
  if sgcTraderOKXIsAlgoOrder(aOrder.OrderType) then
  begin
    DoSendAlgoOrder(aOrder, vInstrument);
    Exit;
  end;
  // ... raises for an order OKX cannot take: the base rejects it
  vBody := sgcTraderOKXOrderBody(aOrder, vInstrument,
    DoMarginModeOf(aOrder.Symbol));
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  vKey := 'POST ' + CS_OKX_PATH_ORDER + '?clOrdId=' + vId + '&instId=' +
    vInstrument.NativeSymbol;
  EnqueueRest(TsgcTraderRestJob.Create([DoCost(CS_SGCTRADER_OKX_BUCKET_TRADE)],
    procedure(aClient: TObject)
    var
      vAck: TsgcTraderOKXOrderAck;
      vError: TsgcTraderOKXError;
      vReason: string;
    begin
      if sgcTraderOKXParseOrderAck(DoSend(aClient, vKey, CS_OKX_PATH_ORDER,
        vBody, True, True), vAck, vError) then
        PostCommand(procedure
          begin
            ApplyOrderAck(vId, vAck.OrdId, vAck.Time);
          end)
      else
      begin
        // ... sCode of the order: a definite refusal
        vReason := DoOKXErrorText(vError);
        PostCommand(procedure
          begin
            ApplyOrderReject(vId, vReason);
          end);
      end;
    end, procedure(E: Exception)
    begin
      DoOrderError(vId, vSymbol, E);
    end));
end;

procedure TsgcTraderBroker_OKX.DoSendAmend(const aOrder: TsgcTraderOrder;
const aNewPrice, aNewQty: TsgcTraderDecimal);
var
  vInstrument: TsgcTraderInstrument;
  vId, vSymbol, vKey, vBody: string;
begin
  if not Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aOrder.Symbol);
  if sgcTraderOKXIsAlgoOrder(aOrder.OrderType) then
  begin
    DoSendAlgoAmend(aOrder, vInstrument, aNewPrice, aNewQty);
    Exit;
  end;
  vBody := sgcTraderOKXAmendBody(aOrder, vInstrument, aNewPrice, aNewQty);
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  vKey := 'POST ' + CS_OKX_PATH_AMEND + '?clOrdId=' + vId + '&instId=' +
    vInstrument.NativeSymbol;
  EnqueueRest(TsgcTraderRestJob.Create([DoCost(CS_SGCTRADER_OKX_BUCKET_TRADE)],
    procedure(aClient: TObject)
    var
      vAck: TsgcTraderOKXOrderAck;
      vError: TsgcTraderOKXError;
    begin
      // ... accepted: the orders channel reports the amended order
      if not sgcTraderOKXParseOrderAck(DoSend(aClient, vKey, CS_OKX_PATH_AMEND,
        vBody, True, True), vAck, vError) then
        ReportMessage(bekError, vSymbol, 'Amend ' + vId + ': ' +
          DoOKXErrorText(vError));
    end, procedure(E: Exception)
    var
      vReason: string;
    begin
      DoPenalize(E);
      vReason := DoErrorText(E);
      if not DoIsDefinite(E) then
        ReportMessage(bekInfo, vSymbol, 'Amend ' + vId + ': status unknown (' +
          vReason + '), the order stream or the next query reports it')
      else
        ReportMessage(bekError, vSymbol, 'Amend ' + vId + ': ' + vReason);
    end));
end;

procedure TsgcTraderBroker_OKX.DoSendCancel(const aOrder: TsgcTraderOrder);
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
  if sgcTraderOKXIsAlgoOrder(aOrder.OrderType) then
  begin
    DoSendAlgoCancel(aOrder, vInstrument);
    Exit;
  end;
  vBody := sgcTraderOKXCancelBody(vInstrument.NativeSymbol, vId);
  vKey := 'POST ' + CS_OKX_PATH_CANCEL + '?clOrdId=' + vId + '&instId=' +
    vInstrument.NativeSymbol;
  EnqueueRest(TsgcTraderRestJob.Create([DoCost(CS_SGCTRADER_OKX_BUCKET_TRADE)],
    procedure(aClient: TObject)
    var
      vAck: TsgcTraderOKXOrderAck;
      vError: TsgcTraderOKXError;
      vReason: string;
    begin
      // ... accepted: the orders channel reports the canceled order
      if sgcTraderOKXParseOrderAck(DoSend(aClient, vKey, CS_OKX_PATH_CANCEL,
        vBody, True, True), vAck, vError) then
        Exit;
      vReason := DoOKXErrorText(vError);
      // ... the order is already final at OKX, not an error
      if vError.Reason = berUnknownOrder then
        PostCommand(procedure
          begin
            DoCancelUnknown(vId, vReason);
          end)
      else
        PostCommand(procedure
          begin
            ApplyCancelReject(vId, vReason);
          end);
    end, procedure(E: Exception)
    var
      vError: TsgcTraderOKXError;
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
      if DoVenueError(E, vError) and (vError.Reason = berUnknownOrder) then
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

function TsgcTraderBroker_OKX.DoSendCancelAll(const aSymbol: string;
const aOrders: TArray<TsgcTraderOrder>): Boolean;
var
  vGroups: TObjectDictionary<string, TList<string>>;
  vIds: TList<string>;
  vSymbols, vChunk: TArray<string>;
  i, j, k, n: Integer;
begin
  // one cancel-batch-orders per symbol and 20 orders; the base moves
  // aOrders to pending_cancel
  vGroups := TObjectDictionary < string, TList < string >>
    .Create([doOwnsValues]);
  try
    for i := 0 to High(aOrders) do
    begin
      // ... stop and take profit orders: cancel-algos, one by one
      if sgcTraderOKXIsAlgoOrder(aOrders[i].OrderType) then
      begin
        DoSendCancel(aOrders[i]);
        Continue;
      end;
      if not vGroups.TryGetValue(aOrders[i].Symbol, vIds) then
      begin
        vIds := TList<string>.Create;
        vGroups.Add(aOrders[i].Symbol, vIds);
      end;
      vIds.Add(aOrders[i].ClientOrderId);
    end;
    vSymbols := vGroups.Keys.ToArray;
    TArray.Sort<string>(vSymbols);
    for k := 0 to High(vSymbols) do
    begin
      vIds := vGroups[vSymbols[k]];
      i := 0;
      while i < vIds.Count do
      begin
        n := vIds.Count - i;
        if n > CS_SGCTRADER_OKX_CANCEL_BATCH_MAX then
          n := CS_SGCTRADER_OKX_CANCEL_BATCH_MAX;
        SetLength(vChunk, n);
        for j := 0 to n - 1 do
          vChunk[j] := vIds[i + j];
        DoCancelBatch(vSymbols[k], vChunk);
        Inc(i, n);
      end;
    end;
  finally
    vGroups.Free;
  end;
  Result := True;
end;

procedure TsgcTraderBroker_OKX.DoCancelBatch(const aSymbol: string;
const aIds: TArray<string>);
var
  vInstrument: TsgcTraderInstrument;
  vSym, vKey, vBody: string;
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
  vBody := sgcTraderOKXCancelBatchBody(vInstrument.NativeSymbol, vList);
  vKey := 'POST ' + CS_OKX_PATH_CANCEL_BATCH + '?instId=' +
    vInstrument.NativeSymbol;
  EnqueueRest(TsgcTraderRestJob.Create([DoCost(CS_SGCTRADER_OKX_BUCKET_TRADE)],
    procedure(aClient: TObject)
    var
      vItems: TArray<TsgcTraderOKXBatchItem>;
      vError: TsgcTraderOKXError;
      vText, vReason: string;
    begin
      vText := DoSend(aClient, vKey, CS_OKX_PATH_CANCEL_BATCH, vBody,
        True, True);
      if not sgcTraderOKXParseBatchAnswer(vText, vItems) then
        raise EsgcTraderBroker.Create('malformed answer');
      if (Length(vItems) = 0) and sgcTraderOKXParseError(vText, vError) then
      begin
        // ... refused as a whole
        vReason := DoOKXErrorText(vError);
        PostCommand(procedure
          var
            j: Integer;
          begin
            for j := 0 to High(vList) do
              ApplyCancelReject(vList[j], vReason);
          end);
        Exit;
      end;
      PostCommand(procedure
        var
          j: Integer;
          vItemReason: string;
        begin
          // ... the accepted ones wait for the orders channel or the order
          // ... timeout, their final status is never guessed
          for j := 0 to High(vItems) do
          begin
            if vItems[j].SCode = 0 then
              Continue;
            vItemReason := 'OKX ' + IntToStr(vItems[j].SCode) + ' ' +
              vItems[j].SMsg;
            if sgcTraderOKXErrorReason(vItems[j].SCode) = berUnknownOrder then
              DoCancelUnknown(vItems[j].ClOrdId, vItemReason)
            else
              ApplyCancelReject(vItems[j].ClOrdId, vItemReason);
          end;
          ReportMessage(bekInfo, vSym, 'Cancel all: sent for ' +
            IntToStr(Length(vList)) +
            ' orders, waiting for their final status');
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

procedure TsgcTraderBroker_OKX.DoQueryOrder(const aOrder: TsgcTraderOrder);
begin
  DoQueryByClientId(aOrder, False);
end;

procedure TsgcTraderBroker_OKX.DoCancelUnknown(const aClientOrderId,
  aReason: string);
var
  vOrder: TsgcTraderOrder;
  vPosition: TsgcTraderPosition;
  vFlat: Boolean;
  vText: string;
begin
  // OKX does not know the order as open: it was filled, canceled or expired
  // before the cancel arrived. The order is reconciled by clOrdId, the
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
    sgcTraderLog.Warn('OKX', vText);
    ReportMessage(bekInfo, vOrder.Symbol, vText);
  end;
  // back to the open status without a message, the query sets the final one
  ApplyCancelReject(aClientOrderId, '');
  DoQueryByClientId(vOrder, True);
end;

procedure TsgcTraderBroker_OKX.DoCancelNotFound(const aClientOrderId,
  aSymbol: string);
var
  vOrder: TsgcTraderOrder;
begin
  // final so long ago that OKX no longer knows it
  if not Orders.TryGetByClientId(aClientOrderId, vOrder) or
    (vOrder.Status in [tosFilled, tosCanceled, tosRejected, tosExpired]) then
    Exit;
  vOrder.Status := tosCanceled;
  ApplyOrderUpdate(vOrder);
  ReportMessage(bekInfo, aSymbol, 'cancel: ' + aClientOrderId +
    ' already final (not found)');
end;

procedure TsgcTraderBroker_OKX.DoQueryByClientId(const aOrder: TsgcTraderOrder;
aAfterCancel: Boolean);
var
  vAfter: Boolean;
  vInstrument: TsgcTraderInstrument;
  vId, vSymbol, vKey, vQuery: string;
begin
  vAfter := aAfterCancel;
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  if not Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) then
  begin
    PostCommand(procedure
      begin
        ApplyQueryFailed(vId, 'Unknown instrument ' + vSymbol);
      end);
    Exit;
  end;
  if sgcTraderOKXIsAlgoOrder(aOrder.OrderType) then
  begin
    DoQueryAlgo(aOrder, aAfterCancel);
    Exit;
  end;
  vQuery := 'instId=' + vInstrument.NativeSymbol + '&clOrdId=' + vId;
  vKey := 'GET ' + CS_OKX_PATH_ORDER + '?clOrdId=' + vId + '&instId=' +
    vInstrument.NativeSymbol;
  EnqueueRest(TsgcTraderRestJob.Create([DoCost(CS_SGCTRADER_OKX_BUCKET_TRADE)],
    procedure(aClient: TObject)
    var
      vUpdates: TArray<TsgcTraderOKXOrderUpdate>;
      vError: TsgcTraderOKXError;
      vText, vReason: string;
      vSkipped: Integer;
    begin
      vText := DoSend(aClient, vKey, CS_OKX_PATH_ORDER, vQuery, False, True);
      if sgcTraderOKXParseError(vText, vError) then
      begin
        vReason := DoOKXErrorText(vError);
        if vError.Reason = berUnknownOrder then
          PostCommand(procedure
            begin
              if vAfter then
                DoCancelNotFound(vId, vSymbol)
              else
                ApplyOrderNotFound(vId, 'Not found at OKX: ' + vReason);
            end)
        else
          PostCommand(procedure
            begin
              ApplyQueryFailed(vId, vReason);
            end);
        Exit;
      end;
      if not sgcTraderOKXParseOrders(vText, BrokerId, Instruments, vUpdates,
        vSkipped) or (Length(vUpdates) = 0) then
        raise EsgcTraderBroker.Create('malformed answer');
      PostCommand(procedure
        begin
          ApplyOrderUpdate(vUpdates[0].Order);
          // ... fills the order made while the private stream was down
          DoCheckFills(vUpdates[0].Order);
          if vAfter and (vUpdates[0].Order.Status in [tosFilled, tosCanceled,
            tosRejected, tosExpired]) then
            ReportMessage(bekInfo, vSymbol, 'cancel: ' + vId +
              ' already final (' + sgcTraderEnumToStr(vUpdates[0]
              .Order.Status) + ')');
        end);
    end, procedure(E: Exception)
    var
      vError: TsgcTraderOKXError;
      vReason: string;
    begin
      DoPenalize(E);
      vReason := DoErrorText(E);
      if DoVenueError(E, vError) and (vError.Reason = berUnknownOrder) then
        PostCommand(procedure
          begin
            if vAfter then
              DoCancelNotFound(vId, vSymbol)
            else
              ApplyOrderNotFound(vId, 'Not found at OKX: ' + vReason);
          end)
      else
        PostCommand(procedure
          begin
            ApplyQueryFailed(vId, vReason);
          end);
    end));
end;

procedure TsgcTraderBroker_OKX.DoUpdatePosition(const aSymbol: string;
aLeverage: Integer);
var
  vPositions: TArray<TsgcTraderPosition>;
  i: Integer;
begin
  vPositions := Positions;
  for i := 0 to High(vPositions) do
    if vPositions[i].Symbol = aSymbol then
    begin
      vPositions[i].Leverage := aLeverage;
      ApplyPosition(vPositions[i]);
      Exit;
    end;
end;

procedure TsgcTraderBroker_OKX.DoSetLeverage(const aSymbol: string;
aLeverage: Integer);
var
  vInstrument: TsgcTraderInstrument;
  vMode: TsgcTraderMarginMode;
  vSymbol, vModeName, vKey, vBody: string;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aSymbol);
  if vInstrument.Kind <> tmkLinearPerp then
    raise EsgcTraderBroker.Create('OKX: the leverage applies to swaps only');
  if (aLeverage < 1) or ((vInstrument.MaxLeverage > 0) and
    (aLeverage > vInstrument.MaxLeverage)) then
    raise EsgcTraderBroker.Create('Leverage ' + IntToStr(aLeverage) +
      ' is outside 1 to ' + IntToStr(vInstrument.MaxLeverage));
  vSymbol := aSymbol;
  // ... set-leverage of a SWAP is per instrument and margin mode
  vMode := DoMarginModeOf(aSymbol);
  vModeName := sgcTraderOKXMarginModeName(vMode);
  vBody := sgcTraderOKXLeverageBody(vInstrument.NativeSymbol, aLeverage, vMode);
  vKey := 'POST ' + CS_OKX_PATH_LEVERAGE + '?instId=' + vInstrument.NativeSymbol
    + '&lever=' + IntToStr(aLeverage) + '&mgnMode=' + vModeName;
  EnqueueRest(TsgcTraderRestJob.Create([DoCost(CS_SGCTRADER_OKX_BUCKET_LEVERAGE)
    ], procedure(aClient: TObject)
    var
      vText: string;
      vError: TsgcTraderOKXError;
      vLeverage: Integer;
    begin
      vText := DoSend(aClient, vKey, CS_OKX_PATH_LEVERAGE, vBody, True, True);
      if sgcTraderOKXParseError(vText, vError) then
        raise EsgcTraderBroker.Create(DoOKXErrorText(vError));
      if not sgcTraderOKXParseLeverage(vText, vLeverage) then
        raise EsgcTraderBroker.Create('malformed answer');
      PostCommand(procedure
        begin
          // ... the leverage OKX answers
          DoUpdatePosition(vSymbol, vLeverage);
          ReportMessage(bekInfo, vSymbol, 'Leverage set to ' +
            IntToStr(vLeverage) + ' (' + vModeName + ')');
        end);
    end, DoRestError('Set leverage', aSymbol)));
end;

procedure TsgcTraderBroker_OKX.DoSetMarginMode(const aSymbol: string;
aMode: TsgcTraderMarginMode);
var
  vInstrument: TsgcTraderInstrument;
  vPosition: TsgcTraderPosition;
begin
  // OKX has no margin type per symbol: the mode is the tdMode of each SWAP
  // order, so it is stored for the next orders and set-leverage
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aSymbol);
  if vInstrument.Kind <> tmkLinearPerp then
    raise EsgcTraderBroker.Create('OKX: the margin mode applies to swaps ' +
      'only, spot orders use cash');
  for vPosition in Positions do
    if (vPosition.Symbol = aSymbol) and (vPosition.Qty.Sign <> 0) and
      (vPosition.MarginMode <> aMode) then
      raise EsgcTraderBroker.Create('close the ' + aSymbol + ' position ' +
        'first: OKX keeps the ' + sgcTraderOKXMarginModeName
        (vPosition.MarginMode) + ' mode of an open position');
  FMarginModes.AddOrSetValue(aSymbol, aMode);
  ReportMessage(bekInfo, aSymbol, 'Margin mode set to ' +
    sgcTraderOKXMarginModeName(aMode) + ', OKX applies it per order');
end;

{ TsgcTraderBroker_OKX, algo orders }

procedure TsgcTraderBroker_OKX.DoSendAlgoOrder(const aOrder: TsgcTraderOrder;
const aInstrument: TsgcTraderInstrument);
var
  vId, vSymbol, vKey, vBody: string;
begin
  // ... raises for an order OKX cannot take: the base rejects it
  vBody := sgcTraderOKXAlgoOrderBody(aOrder, aInstrument,
    DoMarginModeOf(aOrder.Symbol));
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  vKey := 'POST ' + CS_OKX_PATH_ALGO + '?algoClOrdId=' + vId + '&instId=' +
    aInstrument.NativeSymbol;
  EnqueueRest(TsgcTraderRestJob.Create([DoCost(CS_SGCTRADER_OKX_BUCKET_TRADE)],
    procedure(aClient: TObject)
    var
      vAck: TsgcTraderOKXOrderAck;
      vError: TsgcTraderOKXError;
      vReason: string;
    begin
      // ... the exchange id of the order is the algoId until it triggers
      if sgcTraderOKXParseAlgoAck(DoSend(aClient, vKey, CS_OKX_PATH_ALGO, vBody,
        True, True), vAck, vError) then
        PostCommand(procedure
          begin
            ApplyOrderAck(vId, vAck.OrdId, vAck.Time);
          end)
      else
      begin
        // ... sCode of the order: a definite refusal
        vReason := DoOKXErrorText(vError);
        PostCommand(procedure
          begin
            ApplyOrderReject(vId, vReason);
          end);
      end;
    end, procedure(E: Exception)
    begin
      DoOrderError(vId, vSymbol, E);
    end));
end;

procedure TsgcTraderBroker_OKX.DoSendAlgoAmend(const aOrder: TsgcTraderOrder;
const aInstrument: TsgcTraderInstrument;
const aNewPrice, aNewQty: TsgcTraderDecimal);
var
  vChild, vId, vSymbol, vKey, vPath, vBody: string;
  vAlgo: Boolean;
begin
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  vAlgo := not FAlgoChildren.TryGetValue(vId, vChild);
  if vAlgo then
  begin
    // ... native: amend-algos takes stop orders
    vBody := sgcTraderOKXAlgoAmendBody(aOrder, aInstrument, aNewPrice, aNewQty);
    vPath := CS_OKX_PATH_ALGO_AMEND;
    vKey := 'POST ' + vPath + '?algoClOrdId=' + vId + '&instId=' +
      aInstrument.NativeSymbol;
  end
  else
  begin
    // ... triggered: the order it placed is amended
    vBody := sgcTraderOKXAmendBody(aOrder, aInstrument, aNewPrice,
      aNewQty, vChild);
    vPath := CS_OKX_PATH_AMEND;
    vKey := 'POST ' + vPath + '?ordId=' + vChild + '&instId=' +
      aInstrument.NativeSymbol;
  end;
  EnqueueRest(TsgcTraderRestJob.Create([DoCost(CS_SGCTRADER_OKX_BUCKET_TRADE)],
    procedure(aClient: TObject)
    var
      vAck: TsgcTraderOKXOrderAck;
      vError: TsgcTraderOKXError;
      vText: string;
      vOk: Boolean;
    begin
      // ... accepted: the orders-algo or orders channel reports it
      vText := DoSend(aClient, vKey, vPath, vBody, True, True);
      if vAlgo then
        vOk := sgcTraderOKXParseAlgoAck(vText, vAck, vError)
      else
        vOk := sgcTraderOKXParseOrderAck(vText, vAck, vError);
      if not vOk then
        ReportMessage(bekError, vSymbol, 'Amend ' + vId + ': ' +
          DoOKXErrorText(vError));
    end, procedure(E: Exception)
    var
      vReason: string;
    begin
      DoPenalize(E);
      vReason := DoErrorText(E);
      if not DoIsDefinite(E) then
        ReportMessage(bekInfo, vSymbol, 'Amend ' + vId + ': status unknown (' +
          vReason + '), the order stream or the next query reports it')
      else
        ReportMessage(bekError, vSymbol, 'Amend ' + vId + ': ' + vReason);
    end));
end;

procedure TsgcTraderBroker_OKX.DoSendAlgoCancel(const aOrder: TsgcTraderOrder;
const aInstrument: TsgcTraderInstrument);
var
  vChild, vId, vSymbol, vKey, vPath, vBody: string;
  vAlgo: Boolean;
begin
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  vAlgo := not FAlgoChildren.TryGetValue(vId, vChild);
  if vAlgo then
  begin
    vBody := sgcTraderOKXAlgoCancelBody(aInstrument.NativeSymbol, vId);
    vPath := CS_OKX_PATH_ALGO_CANCEL;
    vKey := 'POST ' + vPath + '?algoClOrdId=' + vId + '&instId=' +
      aInstrument.NativeSymbol;
  end
  else
  begin
    // ... triggered: the order it placed is cancelled
    vBody := sgcTraderOKXCancelBody(aInstrument.NativeSymbol, '', vChild);
    vPath := CS_OKX_PATH_CANCEL;
    vKey := 'POST ' + vPath + '?ordId=' + vChild + '&instId=' +
      aInstrument.NativeSymbol;
  end;
  EnqueueRest(TsgcTraderRestJob.Create([DoCost(CS_SGCTRADER_OKX_BUCKET_TRADE)],
    procedure(aClient: TObject)
    var
      vAck: TsgcTraderOKXOrderAck;
      vError: TsgcTraderOKXError;
      vText, vReason: string;
      vOk: Boolean;
    begin
      vText := DoSend(aClient, vKey, vPath, vBody, True, True);
      if vAlgo then
        vOk := sgcTraderOKXParseAlgoAck(vText, vAck, vError)
      else
        vOk := sgcTraderOKXParseOrderAck(vText, vAck, vError);
      // ... accepted: the orders-algo or orders channel reports it
      if vOk then
        Exit;
      vReason := DoOKXErrorText(vError);
      // ... already final or already triggered at OKX, not an error
      if vError.Reason = berUnknownOrder then
        PostCommand(procedure
          begin
            DoCancelUnknown(vId, vReason);
          end)
      else
        PostCommand(procedure
          begin
            ApplyCancelReject(vId, vReason);
          end);
    end, procedure(E: Exception)
    var
      vError: TsgcTraderOKXError;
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
      if DoVenueError(E, vError) and (vError.Reason = berUnknownOrder) then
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

procedure TsgcTraderBroker_OKX.DoQueryAlgo(const aOrder: TsgcTraderOrder;
aAfterCancel: Boolean);
var
  vAfter, vChildQuery: Boolean;
  vInstrument: TsgcTraderInstrument;
  vChild, vId, vSymbol, vKey, vPath, vQuery: string;
begin
  vAfter := aAfterCancel;
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  if not Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) then
  begin
    PostCommand(procedure
      begin
        ApplyQueryFailed(vId, 'Unknown instrument ' + vSymbol);
      end);
    Exit;
  end;
  vChildQuery := FAlgoChildren.TryGetValue(vId, vChild);
  if vChildQuery then
  begin
    vPath := CS_OKX_PATH_ORDER;
    vQuery := 'instId=' + vInstrument.NativeSymbol + '&ordId=' + vChild;
    vKey := 'GET ' + vPath + '?ordId=' + vChild + '&instId=' +
      vInstrument.NativeSymbol;
  end
  else
  begin
    vPath := CS_OKX_PATH_ALGO;
    vQuery := 'algoClOrdId=' + vId;
    vKey := 'GET ' + vPath + '?algoClOrdId=' + vId;
  end;
  EnqueueRest(TsgcTraderRestJob.Create([DoCost(CS_SGCTRADER_OKX_BUCKET_TRADE)],
    procedure(aClient: TObject)
    var
      vUpdates: TArray<TsgcTraderOKXOrderUpdate>;
      vAlgos: TArray<TsgcTraderOKXAlgoUpdate>;
      vError: TsgcTraderOKXError;
      vText, vReason: string;
      vSkipped: Integer;
    begin
      vText := DoSend(aClient, vKey, vPath, vQuery, False, True);
      if sgcTraderOKXParseError(vText, vError) then
      begin
        vReason := DoOKXErrorText(vError);
        if vError.Reason = berUnknownOrder then
          PostCommand(procedure
            begin
              if vAfter then
                DoCancelNotFound(vId, vSymbol)
              else
                ApplyOrderNotFound(vId, 'Not found at OKX: ' + vReason);
            end)
        else
          PostCommand(procedure
            begin
              ApplyQueryFailed(vId, vReason);
            end);
        Exit;
      end;
      if vChildQuery then
      begin
        if not sgcTraderOKXParseOrders(vText, BrokerId, Instruments, vUpdates,
          vSkipped) or (Length(vUpdates) = 0) then
          raise EsgcTraderBroker.Create('malformed answer');
        PostCommand(procedure
          var
            vOrder: TsgcTraderOrder;
          begin
            vOrder := vUpdates[0].Order;
            vOrder.ClientOrderId := vId;
            DoMergeChild(vOrder);
            ApplyOrderUpdate(vOrder);
            if vAfter and (vOrder.Status in [tosFilled, tosCanceled,
              tosRejected, tosExpired]) then
              ReportMessage(bekInfo, vSymbol,
                'cancel: ' + vId + ' already final (' +
                sgcTraderEnumToStr(vOrder.Status) + ')');
          end);
      end
      else
      begin
        if not sgcTraderOKXParseAlgoOrders(vText, BrokerId, Instruments, vAlgos,
          vSkipped) or (Length(vAlgos) = 0) then
          raise EsgcTraderBroker.Create('malformed answer');
        PostCommand(procedure
          begin
            DoApplyAlgo(vAlgos[0], True, vAfter);
          end);
      end;
    end, procedure(E: Exception)
    var
      vError: TsgcTraderOKXError;
      vReason: string;
    begin
      DoPenalize(E);
      vReason := DoErrorText(E);
      if DoVenueError(E, vError) and (vError.Reason = berUnknownOrder) then
        PostCommand(procedure
          begin
            if vAfter then
              DoCancelNotFound(vId, vSymbol)
            else
              ApplyOrderNotFound(vId, 'Not found at OKX: ' + vReason);
          end)
      else
        PostCommand(procedure
          begin
            ApplyQueryFailed(vId, vReason);
          end);
    end));
end;

procedure TsgcTraderBroker_OKX.DoApplyAlgo(const aUpdate
  : TsgcTraderOKXAlgoUpdate; aQueried, aAfterCancel: Boolean);
var
  vOrder: TsgcTraderOrder;
  vId: string;
begin
  vId := aUpdate.Order.ClientOrderId;
  if aUpdate.UnknownType or (vId = '') then
  begin
    if aQueried then
      ApplyQueryFailed(vId, 'OKX ' + vId + ': not a stop or take profit order');
    Exit;
  end;
  if aUpdate.Triggered then
  begin
    // ... the order it placed carries the state from now on (orders channel)
    if (aUpdate.ChildOrdId <> '') and not FAlgoChildren.ContainsKey(vId) then
    begin
      FAlgoChildren.Add(vId, aUpdate.ChildOrdId);
      ReportMessage(bekInfo, aUpdate.Order.Symbol,
        'OKX ' + vId + ' triggered, order ' + aUpdate.ChildOrdId);
    end;
    if not aQueried then
      Exit;
    if FAlgoChildren.ContainsKey(vId) and Orders.TryGetByClientId(vId, vOrder)
    then
      DoQueryAlgo(vOrder, aAfterCancel)
    else
      ApplyQueryFailed(vId, 'OKX ' + vId + ' triggered without an order id');
    Exit;
  end;
  if aUpdate.Order.Status = tosUnknown then
  begin
    if aQueried then
      ApplyQueryFailed(vId, 'OKX ' + vId + ': algo state ' + aUpdate.State);
    Exit;
  end;
  ApplyOrderUpdate(aUpdate.Order);
  if aAfterCancel and (aUpdate.Order.Status in [tosFilled, tosCanceled,
    tosRejected, tosExpired]) then
    ReportMessage(bekInfo, aUpdate.Order.Symbol,
      'cancel: ' + vId + ' already final (' + sgcTraderEnumToStr
      (aUpdate.Order.Status) + ')');
end;

function TsgcTraderBroker_OKX.DoFetchFillsPage(aClient: TObject;
const aInstType, aInstId, aOrdId, aAfter: string): string;
var
  vInstType, vInstId, vOrdId, vAfter, vKey: string;
  vError: TsgcTraderOKXError;
begin
  // ... GET /api/v5/trade/fills by instType, instId and ordId, newest first,
  // ... paged by billId (the key in the order of the query of GetFills)
  vInstType := aInstType;
  vInstId := aInstId;
  vOrdId := aOrdId;
  vAfter := aAfter;
  vKey := 'GET ' + CS_OKX_PATH_FILLS + '?instType=' + aInstType + '&instId=' +
    aInstId + '&ordId=' + aOrdId;
  if aAfter <> '' then
    vKey := vKey + '&after=' + aAfter;
  vKey := vKey + '&limit=' + IntToStr(CS_SGCTRADER_OKX_FILLS_PAGE);
  Result := FetchRest(aClient, vKey, function(aRestClient: TObject): string
    begin
      try
        Result := TsgcHTTP_API_OKX(aRestClient).GetFills(vInstType, vInstId,
          vOrdId, vAfter, '', CS_SGCTRADER_OKX_FILLS_PAGE);
      except
        on E: EsgcHTTPAPIProtocolException do
          raise EsgcTraderBrokerHttp.Create(E.ErrorCode, E.RetryAfterMs,
            E.ErrorMessage);
      end;
    end);
  if sgcTraderOKXParseError(Result, vError) then
    raise EsgcTraderBroker.CreateFmt('OKX %d %s', [vError.Code, vError.Msg]);
end;

procedure TsgcTraderBroker_OKX.DoApplyFillOnce(const aFill: TsgcTraderFill);
var
  vSum: TsgcTraderDecimal;
begin
  // ... engine worker: a tradeId is applied once, from the push or a page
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

procedure TsgcTraderBroker_OKX.DoCheckFills(const aOrder: TsgcTraderOrder);
var
  vOrdId: string;
  vSum: TsgcTraderDecimal;
begin
  // ... the filled quantity of the order (reconcile or query by clOrdId) is
  // ... larger than the sum of the fills already applied: trades made while
  // ... the private stream was down are read over REST. A triggered algo
  // ... order keeps the algoId, its trades carry the ordId of its order
  if aOrder.FilledQty.Sign <= 0 then
    Exit;
  if not sgcTraderOKXIsAlgoOrder(aOrder.OrderType) then
    vOrdId := aOrder.ExchangeOrderId
  else if not FAlgoChildren.TryGetValue(aOrder.ClientOrderId, vOrdId) then
    vOrdId := '';
  if vOrdId = '' then
    Exit;
  if not FFillQty.TryGetValue(vOrdId, vSum) then
    vSum := TsgcTraderDecimal.Zero;
  if aOrder.FilledQty > vSum then
    DoFetchFills(aOrder, vOrdId);
end;

procedure TsgcTraderBroker_OKX.DoFetchFills(const aOrder: TsgcTraderOrder;
const aOrdId: string);
var
  vInstrument: TsgcTraderInstrument;
  vInstType, vInstId, vOrdId, vCid, vSymbol: string;
begin
  if not Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) then
    Exit;
  if vInstrument.Kind = tmkSpot then
    vInstType := 'SPOT'
  else
    vInstType := 'SWAP';
  vInstId := vInstrument.NativeSymbol;
  vOrdId := aOrdId;
  vCid := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  EnqueueRest(TsgcTraderRestJob.Create([DoCost(CS_SGCTRADER_OKX_BUCKET_TRADE)],
    procedure(aClient: TObject)
    var
      vAll, vPage: TArray<TsgcTraderFill>;
      vBody, vAfter: string;
      vSkipped, vCount, vPages: Integer;
    begin
      vAll := nil;
      vAfter := '';
      vPages := 0;
      repeat
        // ... the job pays the first page, every later page waits here
        if vPages > 0 then
          DoAcquirePage('fills');
        vBody := DoFetchFillsPage(aClient, vInstType, vInstId, vOrdId, vAfter);
        if not sgcTraderOKXParseFills(vBody, BrokerId, Instruments, vPage,
          vSkipped) or not DoOKXPageLast(vBody, 'billId', vCount, vAfter) then
          raise EsgcTraderBroker.Create('malformed fills');
        vAll := vAll + vPage;
        Inc(vPages);
      until (vCount < CS_SGCTRADER_OKX_FILLS_PAGE) or (vAfter = '') or
        (vPages >= CS_SGCTRADER_OKX_FILLS_MAX_PAGES);
      PostCommand(procedure
        var
          vFill: TsgcTraderFill;
          j: Integer;
        begin
          for j := 0 to High(vAll) do
          begin
            vFill := vAll[j];
            // ... the order of a triggered algo order has no clOrdId: its
            // ... fills go to the app order, as on the orders channel
            if vFill.ClientOrderId = '' then
              vFill.ClientOrderId := vCid;
            DoApplyFillOnce(vFill);
          end;
        end);
    end, DoRestError('Fills', vSymbol)));
end;

procedure TsgcTraderBroker_OKX.DoMergeChild(var aOrder: TsgcTraderOrder);
var
  vOld: TsgcTraderOrder;
begin
  if sgcTraderOKXIsAlgoOrder(aOrder.OrderType) or (aOrder.ClientOrderId = '') or
    not Orders.TryGetByClientId(aOrder.ClientOrderId, vOld) or
    not sgcTraderOKXIsAlgoOrder(vOld.OrderType) then
    Exit;
  FAlgoChildren.AddOrSetValue(aOrder.ClientOrderId, aOrder.ExchangeOrderId);
  // ... the app order keeps the algoId as its exchange id (the order store
  // ... refuses a second exchange id); the ordId stays in FAlgoChildren
  aOrder.ExchangeOrderId := vOld.ExchangeOrderId;
  aOrder.OrderType := vOld.OrderType;
  aOrder.TimeInForce := vOld.TimeInForce;
  aOrder.StopPrice := vOld.StopPrice;
  aOrder.ReduceOnly := vOld.ReduceOnly or aOrder.ReduceOnly;
  if aOrder.Price.IsZero then
    aOrder.Price := vOld.Price;
end;

function TsgcTraderBroker_OKX.DoDropPublic: Boolean;
begin
  Result := True;
  // ... a replay has no socket: the down item its OnDisconnect pushes
  if Offline then
  begin
    DoSocketPush(CS_SGCTRADER_OKX_CH_PUBLIC_CONN, CS_SGCTRADER_OKX_CONN_DOWN);
    DoSocketPush(CS_SGCTRADER_OKX_CH_BUSINESS_CONN, CS_SGCTRADER_OKX_CONN_DOWN);
    Exit;
  end;
  // ... the socket closes under the client and its WatchDog reconnects;
  // ... a connection already down is reconnecting
  if (FSinks[oepPublic] <> nil) and (FSinks[oepPublic].FClient <> nil) then
    DoDropConnection(FSinks[oepPublic].FClient);
  if (FSinks[oepBusiness] <> nil) and (FSinks[oepBusiness].FClient <> nil) then
    DoDropConnection(FSinks[oepBusiness].FClient);
end;

function TsgcTraderBroker_OKX.DoPublicKeepAliveMs: Int64;
begin
  // ... a quiet book stays silent: the component pings after 15 s without
  // ... a message, its pong is counted as public data (TSink.OnMessage)
  Result := 15000;
end;

end.
