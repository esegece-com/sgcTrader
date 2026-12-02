{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Broker;

{$I sgcVer.inc}
{ Abstract broker and its engine. Every venue adapter (Paper, Binance Spot,
  Binance USD-M, Bybit, OKX, ...) descends from TsgcTraderBroker, sets its
  capabilities with SetCapabilities in its constructor, adds its rate limit
  buckets to RateLimiter and implements the Do* methods.

  Threads
  - Owner thread (the UI): Create, Destroy, Start and Stop, never
  concurrently and never from the engine worker or a REST worker.
  HasCredentials, RestThreads, OrderTimeoutMs, StaleAfterMs, Recorder,
  Offline and RestFixtures are set before Start.
  - Any thread, never blocking: the commands (Subscribe, Unsubscribe,
  RequestCandles, PlaceOrder, AmendOrder, CancelOrder, CancelAll,
  SetLeverage, SetMarginMode, KillSwitch), DrainEvents and the accessors
  (Book, Candles,
  TryGetTicker, TryGetFunding, Positions, Balances, RecentTrades). A command
  returns at once and runs later on the engine worker; commands are
  ignored while the broker is not started.
  - Socket threads (any thread): PushInbound and PushReplay only queue
  (Channel, RecvMs, Raw); private items are critical (never dropped). The
  Notify* methods may be called from any thread: on another thread they are
  queued as a command, on the engine worker they run at once (an adapter
  that wants them recorded and replayed in order forwards them as inbound
  items on its own channel and calls them from DoHandleMessage).
  NotifyPublicMessage and NotifyServerTime go straight to the thread safe
  Session and Clock.
  - Engine worker (one per broker) owns every mutable store. It waits on the
  inbound queue, the command queue and a 100 ms housekeeping tick (real
  time), then drains up to 512 inbound items and up to 256 commands per
  batch, calls DoHandleMessage for each inbound item, runs the commands and
  publishes the coalesced change events of the batch. The Apply* methods,
  ApplyInstruments, ApplyCandleHistory and CompleteReconcile are engine
  worker only and raise EsgcTraderBroker on any other thread; the adapter
  calls them from DoHandleMessage or from a command posted with
  PostCommand. Every Do* method except DoCreateRestClient runs on the
  engine worker.
  - REST workers (RestThreads, default 2): each one creates its own client
  with DoCreateRestClient on its own thread and frees it when it stops. A
  job (EnqueueRest, any thread) first waits for its rate limit costs
  (TryAcquire polled at most every 50 ms, up to 30 s, interrupted by Stop),
  then Run executes with the worker's client. A Run that waits again in
  RateLimiter.Acquire (a paged reconcile) is interrupted by Stop too: the
  stop event is the CancelEvent of RateLimiter, so Acquire returns False
  within 50 ms and the job ends like a failed acquire. Run and OnError never
  mutate
  stores, they hand results to the engine worker with PostCommand. An
  exception in Run, or a failed acquire, calls OnError on the REST thread
  inside the except block (so the adapter may read the exception, for
  example map HTTP 429/418 and Retry-After with PenalizeHttp) or, when
  OnError is nil, posts a bekError event.

  Event order
  - Start: Session.Start(HasCredentials), REST workers, engine worker, then
  on the engine worker DoLoadInstruments, DoConnectPublic and, with
  HasCredentials, DoConnectPrivate (neither of the two with Offline).
  - Stop: the engine worker runs DoDisconnect and ends, the REST workers end
  (a job in flight finishes first, so the adapter client's own timeout
  bounds Stop), queued jobs, inbound items and commands are discarded,
  Session.Stop.
  - NotifyPrivateReady: Session.PrivateReady, Session.ReconcileStarted and
  DoReconcile(aGeneration). The adapter answers on the engine worker with
  CompleteReconcile(aGeneration, ...): Orders.Reconcile(complete), the
  positions and balances stores replaced, DoQueryOrder for every order left
  unknown and Session.ReconcileDone once every one of those queries has its
  answer (see Adapter rules). A result of an older generation (a reconnect
  happened meanwhile) is ignored.
  - PlaceOrder: the client order id is returned at once; on the engine
  worker Session.TradingAllowed, the instrument, Risk.Check (rcBlock and
  rcConfirm end as bekRiskBlocked and bekRiskConfirm events; the UI asks
  the user and calls PlaceOrder again with the order of the event and
  aConfirmed True), Orders.Submit (bekOrderChanged pending_new) and
  DoSendOrder. An exception in DoSendOrder rejects the order.
  - AmendOrder: with DoCanAmend, Risk.Check of the amended order and
  DoSendAmend (same client order id). Without it, RequestCancel and
  DoSendCancel; when the cancel is confirmed (status canceled) the
  replacement is placed through the PlaceOrder path, with the new client
  order id returned by AmendOrder and the new quantity minus the quantity
  the old order filled. A rejected cancel or a fill drops the replacement
  (bekInfo).
  - CancelAll and KillSwitch: orders in new or partially_filled are
  canceled at once (with one venue request when DoSendCancelAll answers
  True, see Adapter rules), orders still pending_new when their ack
  arrives.
  KillSwitch locks Risk first, so nothing new is sent.
  - Housekeeping: Orders.CheckTimeouts with the clock and DoQueryOrder for
  every order moved to unknown (nothing is ever resent); market data
  staleness (Session.IsStale(StaleAfterMs) while the public channel is up
  and something is subscribed) and the end of a rate limit block, both
  reported as bekSessionState.
  - Events (DrainEvents): bekInstrumentsLoaded, bekOrderChanged, bekFill,
  bekRiskConfirm, bekRiskBlocked and bekSessionState are critical, never
  dropped and in the order they happened. bekTicker (also funding),
  bekBookChanged, bekTrades, bekCandles, bekPosition and bekBalance are
  coalesced: at most one is pending per kind, symbol (asset for balances)
  and interval until the UI drains it, and the UI then pulls the current
  data with the accessors (the book version tells it to call GetTop). An
  empty Symbol in bekPosition or bekBalance means the whole store was
  replaced by a reconcile. bekError and bekInfo are dropped when the event
  queue is full.

  Recording: with Recorder assigned, PushInbound records every item; a
  private item is recorded with the channel prefixed by
  CS_SGCTRADER_BROKER_PRIVATE_MARK, and PushReplay feeds a record of
  TsgcTraderPlayer back (without recording it again).

  Market data tap (Phase 2.2, used by the Paper broker): with MarketTap set
  before Start, this broker also forwards every normalized public item to
  the tap broker, run on the tap's engine worker (PostCommand, critical, in
  the order they happened here): instruments (re-keyed to the tap's
  BrokerId), trades (then the tap's DoTapTrade), candles, candle history,
  funding (then DoTapFunding), the public channel up and down, liveness
  (Session.PublicMessage of the tap), and once per batch a full copy of
  every book that changed (a book that is not valid resets the tap's book,
  which is only fed while the tap has subscribed it). Tickers go once per
  publish as well: the newest ticker of every symbol that changed, with its
  newest stamp, all in one command, so a burst of best bid and ask updates
  (most of the inbound items of a busy venue) does not queue one tap
  command and one tap wake per update ahead of the trades. A tap engine
  that falls behind (a starved process) holds at most one book copy and
  one ticker per symbol: a newer one replaces the one not applied yet and
  the queued command applies the newest, with the newest stamp. Trades,
  candles, instruments, funding and the channel events stay one command
  each, in order, never merged (the paper fills come from the trades). The tap
  keeps its own stores and coalesced events, so the UI reads it like any
  broker. Base additions for it: MarketTap, DoTapTrade, DoTapFunding,
  DoTick (end of every housekeeping tick), ReportMessage, and Start and
  Stop are virtual.

  Receive stamp (Phase 7.4, latency budget socket receive to painted):
  PushInbound and PushReplay stamp every item with sgcTraderMonoMs when it
  is pushed (local monotonic time, also for a replayed record: its RecvMs
  is the wall time of the recording run and is never the stamp; RecvMs
  still goes to DoHandleMessage unchanged). The engine holds the stamp of
  the item while DoHandleMessage runs, so every change it causes is marked
  with it, and DoPublish keeps per coalesce key the newest stamp not yet
  taken. Items forwarded to the market data tap carry the stamp of the
  source item (the book copy of a batch carries the newest stamp of that
  book in the batch). TakeRecvStamp returns that stamp and resets it to 0:
  0 when no inbound item changed the data since the previous take (REST
  history and snapshots, resubscribe refresh, changes made by commands).

  Publish policy (Phase 7.4, budget socket receive to painted): the engine
  applies the inbound items in batches and publishes the dirty coalesced
  events when a round has drained the inbound queue, after every private
  item, and while a flood keeps the queue busy at the latest
  CS_SGCTRADER_BROKER_PUBLISH_MAX_MS after a change, so a flood of deltas
  cannot starve publishing. bekTicker, bekBookChanged, bekTrades and
  bekCandles are rate capped per coalesce key (GCRA): a key publishes at
  once while one of its CS_SGCTRADER_BROKER_PUBLISH_BURST slots is free,
  else it is held, with its newest stamp, for its next slot (one every
  CS_SGCTRADER_BROKER_PUBLISH_KEY_MS, about one per 60 Hz frame), so the
  first update after a quiet period never waits and a busy key publishes
  at most 1000 div KEY_MS times per second plus the burst. The engine
  waits for a held event with a high resolution timer. Private events
  (orders, fills, positions, balances) are never held, and a broker with
  a MarketTap is not capped (the tap caps its own output). OnEventsReady
  is called on the engine worker after a round that pushed events, so the
  consumer (the hub pump) drains at once instead of on its next poll.

  Adapter rules (every adapter is testable with no network and no keys;
  the conformance suite QA\Source\sgcTraderTests_Conformance.pas checks
  them)
  - Offline start: with Offline set before Start, Start runs the engine,
  the REST pool and DoLoadInstruments but never calls DoConnectPublic or
  DoConnectPrivate, and the test feeds recorded traffic with PushReplay.
  DoSubscribe, DoUnsubscribe and every other method that writes to a
  socket only remember what to send while that socket is not connected.
  Connection events (connected, disconnected, login answers) that must be
  replayed in order are pushed as inbound items and turned into Notify*
  calls by DoHandleMessage.
  - REST fixtures: every REST request of the adapter goes through
  FetchRest, on its REST worker, with a stable request key: the method, a
  space and the path, plus "?" and the query parameters sorted by name
  when they select the answer, without the volatile ones (timestamp,
  recvWindow, signature, nonce), for example 'GET /api/v3/exchangeInfo' or
  'GET /api/v3/depth?limit=1000&symbol=BTCUSDT'. With RestFixtures
  assigned FetchRest returns RestFixtures(aKey) and never calls aFetch.
  The provider raises EsgcTraderBroker for a key it does not know (the
  test reports the miss) and EsgcTraderBrokerHttp (Status, RetryAfterMs,
  Body) to answer with an HTTP error. aFetch turns the HTTP error of the
  venue client (EsgcHTTPAPIProtocolException) into EsgcTraderBrokerHttp,
  so the OnError of the job handles one exception class, with fixtures and
  on the network (PenalizeHttp(Status, RetryAfterMs) for 429 and 418).
  - Pure parsing: REST bodies are turned into unified records by pure
  functions (input the raw JSON and the values they need, such as the
  instruments; output records; no I/O, no broker state, no engine calls),
  so the conformance suite can also test them directly. The REST job only
  fetches, parses and hands the records to the engine worker with
  PostCommand.
  - Venue cancel all: CancelAll and KillSwitch call DoSendCancelAll(aSymbol,
  aOrders) with the new and partially filled orders (aSymbol empty: every
  symbol). An adapter whose venue cancels them with one request sends it
  (one per symbol when the venue needs it, Binance DELETE
  /api/v3/openOrders) and answers True: the base then moves every one of
  aOrders to pending_cancel and calls no DoSendCancel. False (the default)
  or an exception keeps one DoSendCancel per order. The results come back
  as for DoSendCancel (ApplyOrderUpdate canceled, ApplyCancelReject).
  - Leverage and margin mode: SetLeverage (bcLeverage) and SetMarginMode
  (bcMarginMode) run DoSetLeverage and DoSetMarginMode on the engine
  worker; without the capability, or when the adapter raises, the base
  reports bekError. The adapter sends one REST job; on success it updates
  the stored position of the symbol (ApplyPosition with the new Leverage
  or MarginMode) when there is one and reports bekInfo, a refusal is a
  bekError. A venue answer that the value is already set (Binance USD-M
  -4046) counts as success.
  - Orders that left the open list while disconnected: a managed order
  that is not final and is absent from the open orders of a reconcile
  moves to unknown and is queried by client order id with DoQueryOrder,
  the path of an order timeout; its final status is never guessed.
  ReconcileDone, and so trading, waits until every one of those queries
  has its answer: ApplyOrderUpdate with the venue status, the cumulative
  FilledQty and the AvgFillPrice (the fills detail, such as Binance
  myTrades, is not required in v1), ApplyOrderNotFound when the venue
  does not know the order (rejected when it was never acknowledged, else
  canceled with the filled quantity known here) or ApplyQueryFailed. An
  order still unknown after a not found or failed answer, and no answer
  within OrderTimeoutMs, fail the reconcile (ReconcileDone False). }

interface

uses
  System.SysUtils, System.Classes, System.SyncObjs, System.Generics.Collections,
  // sgc
  sgcWebSocket, sgcTrader_Decimal, sgcTrader_Types, sgcTrader_Instruments,
  sgcTrader_OrderBook, sgcTrader_Candles, sgcTrader_Orders, sgcTrader_Risk,
  sgcTrader_RateLimit, sgcTrader_Clock, sgcTrader_Session, sgcTrader_Bus,
  sgcTrader_Replay, sgcTrader_Log;

const
  CS_SGCTRADER_BROKER_TICK_MS = 100;
  { a retired sink is freed once its stop has held this long
    (TsgcTraderRetiredSinks) }
  CS_SGCTRADER_BROKER_RETIRED_GRACE_MS = 5000;
  { a subscription held for the first instruments whose symbol they do not
    list waits this long before it is sent or refused: the screen moves its
    first symbols to listed ones within a second (sgcTrader_UI_Main) }
  CS_SGCTRADER_BROKER_HELD_GRACE_MS = 5000;
  CS_SGCTRADER_BROKER_REST_THREADS = 2;
  // period of the candle cache write back (also on unsubscribe and Stop)
  CS_SGCTRADER_BROKER_CANDLE_SAVE_MS = 180000;
  CS_SGCTRADER_BROKER_ACQUIRE_TIMEOUT_MS = 30000;
  { the text of the error a REST job ends with when the broker stops while
    the job waits for its rate limit }
  CS_SGCTRADER_BROKER_STOPPED = 'Broker stopped';
  CS_SGCTRADER_BROKER_STALE_MS = 10000;
  CS_SGCTRADER_BROKER_TRADES_SIZE = 500;
  { a trade whose id is one of the newest ones of its symbol is a repeated
    frame (the overlap after a public reconnect) and is dropped }
  CS_SGCTRADER_BROKER_TRADES_DEDUP = 64;
  { penalty when a 429 / 418 carries no Retry-After }
  CS_SGCTRADER_BROKER_RETRY_429_MS = 1000;
  CS_SGCTRADER_BROKER_RETRY_418_MS = 120000;
  { channel prefix of the private items in a recording }
  CS_SGCTRADER_BROKER_PRIVATE_MARK = '!';
  { publish policy (see Publish policy): the longest a change waits for its
    publish while a flood keeps the inbound queue busy }
  CS_SGCTRADER_BROKER_PUBLISH_MAX_MS = 8;
  { per rate capped key: one publish slot every KEY_MS (about one per 60 Hz
    frame) and a burst of BURST slots after a quiet period }
  CS_SGCTRADER_BROKER_PUBLISH_KEY_MS = 16;
  CS_SGCTRADER_BROKER_PUBLISH_BURST = 4;

type
  EsgcTraderBroker = class(Exception);

  { a method of the sink, bound when it is retired: a plain method pointer,
    so no variable of the caller is captured }
  TsgcTraderSinkStopped = function: Boolean of object;

  { the stopped sinks (socket components) of an adapter: a retired sink is
    freed once its check aStopped (no start or stop thread of its client
    left and the client closed) has held for
    CS_SGCTRADER_BROKER_RETIRED_GRACE_MS, so the library can no longer call
    into it; a sink whose stop has not completed stays, the destructor
    frees whatever is left (Add and Sweep: engine worker, or the broker
    destructor once the engine has stopped) }
  TsgcTraderRetiredSinks = class
  private type
    TEntry = record
      Sink: TObject;
      Stopped: TsgcTraderSinkStopped;
      { the stop was seen completed at StoppedMs }
      Seen: Boolean;
      StoppedMs: Int64;
    end;
  private
    FEntries: TList<TEntry>;
    function GetCount: Integer;
  public
    constructor Create;
    destructor Destroy; override;
    procedure Add(aSink: TObject; const aStopped: TsgcTraderSinkStopped);
    { frees the sinks whose stop has completed for the grace; a sink seen
      running again (a late start or stop thread) starts its grace anew }
    procedure Sweep(aNowMs: Int64);
    property Count: Integer read GetCount;
  end;

  { the WebSocket client of a sink: its Start and Stop requests are tracked
    so the sink knows when none is in flight. The client thread of the
    library applies only the last request queued before it takes the client
    lock and drops the earlier ones without any result
    (sgcWebSocket_Client_Base, TClientThread.Execute), so a count of requests
    and results would stay above zero; here a request is in flight until a
    client thread has applied the state the last request asked for, whatever
    was dropped before it }
  TsgcTraderWSClient = class(TsgcWebSocketClient)
  private
    { bit 0: a request is in flight; bit 1: the last request is a start }
    FRequest: Integer;
  protected
    procedure SetActive(const Value: Boolean); override;
  public
    { queues a start (aActive True) or a stop in a client thread and returns
      at once }
    procedure Request(aActive: Boolean);
    { no request is in flight }
    function Idle: Boolean;
    { waits up to aTimeoutMs until Idle, False on timeout }
    function WaitIdle(aTimeoutMs: Integer): Boolean;
  end;

  { sends one SUBSCRIBE (aSubscribe True) or UNSUBSCRIBE frame with the
    stream names of a market data connection }
  TsgcTraderStreamSend = reference to procedure(aSubscribe: Boolean;
    const aNames: TArray<string>);

  { batches and paces the stream subscriptions of one market data
    connection. A venue closes a connection that receives too many messages
    per second (Binance: 5 on spot, 10 on USD-M futures, PING and PONG frames
    included), so Subscribe and Unsubscribe only queue the stream names and
    Flush sends them in as few frames as possible: the pending unsubscribes
    in one UNSUBSCRIBE frame, then the pending subscribes in one SUBSCRIBE
    frame (at most aMaxBatch names per frame), never more than aMaxMessages
    frames in any aWindowMs (sliding window). A name is sent once: a
    subscribe and an unsubscribe of the same pending name cancel each other.
    Engine worker only, not thread safe; aSend runs inside Flush. }
  TsgcTraderStreamPacer = class
  private
    FMaxMessages: Integer;
    FWindowMs: Integer;
    FMaxBatch: Integer;
    FSend: TsgcTraderStreamSend;
    FTimeSource: TsgcTraderTimeSource;
    FTimes: TQueue<Int64>;
    FSub: TList<string>;
    FUnsub: TList<string>;
    function DoTake(aList: TList<string>): TArray<string>;
    procedure DoTrim(aNow: Int64);
  public
    { aTimeSource nil uses sgcTraderUtcNowMs; pass a monotonic source }
    constructor Create(aMaxMessages, aWindowMs, aMaxBatch: Integer;
      const aSend: TsgcTraderStreamSend;
      const aTimeSource: TsgcTraderTimeSource = nil);
    destructor Destroy; override;
    { queues a stream the connection does not hold. Returns True when it
      cancelled a pending unsubscribe of the stream instead: the connection
      still holds it and nothing is sent }
    function Subscribe(const aName: string): Boolean;
    { drops the pending subscribe of the stream, otherwise queues its
      unsubscribe when the connection holds it (aHeld) }
    procedure Unsubscribe(const aName: string; aHeld: Boolean);
    { drops every pending name (a new connection component holds nothing);
      the frames already sent stay in the window }
    procedure Clear;
    { counts aMessages frames written now by someone else on the connection
      (the replay of the subscriptions after a reconnect) }
    procedure Charge(aMessages: Integer);
    { sends what the window allows now; returns the number of frames sent }
    function Flush: Integer;
    { names waiting for a frame }
    function PendingCount: Integer;
  end;

  { HTTP error of a REST request (see Adapter rules); RetryAfterMs <= 0 when
    the answer had no Retry-After }
  EsgcTraderBrokerHttp = class(EsgcTraderBroker)
  private
    FStatus: Integer;
    FRetryAfterMs: Int64;
    FBody: string;
  public
    constructor Create(aStatus: Integer; aRetryAfterMs: Int64 = 0;
      const aBody: string = '');
    property Status: Integer read FStatus;
    property RetryAfterMs: Int64 read FRetryAfterMs;
    property Body: string read FBody;
  end;

  TsgcTraderBrokerCapability = (bcSpot, bcLinearPerp, bcAmend, bcWSOrderEntry,
    bcBracketOrders, bcTestnet, bcDemo, bcLeverage, bcMarginMode);
  TsgcTraderBrokerCapabilities = set of TsgcTraderBrokerCapability;

  TsgcTraderStream = (stTicker, stBook, stTrades, stCandles);
  TsgcTraderStreams = set of TsgcTraderStream;

  TsgcTraderBrokerEventKind = (bekInstrumentsLoaded, bekTicker, bekBookChanged,
    bekTrades, bekCandles, bekOrderChanged, bekFill, bekPosition, bekBalance,
    bekSessionState, bekRiskConfirm, bekRiskBlocked, bekError, bekInfo);

  { Symbol: unified symbol (asset for bekBalance). Version: book version,
    order manager version or instrument count. Order: bekOrderChanged and
    the risk events. Fill: bekFill. SessionState: bekSessionState. Text:
    reason or message. }
  TsgcTraderBrokerEvent = record
    Kind: TsgcTraderBrokerEventKind;
    Symbol: string;
    Interval: TsgcTraderInterval;
    Version: Int64;
    { coalesced kinds: the newest receive stamp (sgcTraderMonoMs) behind the
      change in its engine batch, 0 when none; snapshots use TakeRecvStamp }
    RecvStampMs: Int64;
    Order: TsgcTraderOrder;
    Fill: TsgcTraderFill;
    SessionState: TsgcTraderSessionState;
    Text: string;
  end;

  TsgcTraderRestRun = reference to procedure(aClient: TObject);
  TsgcTraderRestError = reference to procedure(E: Exception);
  { REST request of an adapter: runs on a REST worker with its client and
    returns the response body }
  TsgcTraderRestFetch = reference to function(aClient: TObject): string;
  { REST fixture provider: the response body of a request key (see Adapter
    rules); called on the REST workers, so it is thread safe }
  TsgcTraderRestFixtures = reference to function(const aKey: string): string;

  { Run gets the REST client of the worker (from DoCreateRestClient) }
  TsgcTraderRestJob = record
    Costs: TArray<TsgcTraderRateCost>;
    Run: TsgcTraderRestRun;
    OnError: TsgcTraderRestError;
    class function Create(const aCosts: array of TsgcTraderRateCost;
      const aRun: TsgcTraderRestRun; const aOnError: TsgcTraderRestError = nil)
      : TsgcTraderRestJob; static;
  end;

  TsgcTraderBroker = class
  private type
    TInbound = record
      Channel: string;
      RecvMs: Int64;
      // sgcTraderMonoMs when pushed (see Receive stamp)
      StampMs: Int64;
      Raw: string;
      IsPrivate: Boolean;
    end;

    // market data tap, receiver side: a book copy or a ticker posted by the
    // source and not applied yet (see Market data tap)
    TTapBook = record
      Valid: Boolean;
      Bids: TsgcTraderBookLevels;
      Asks: TsgcTraderBookLevels;
      Version: Int64;
      StampMs: Int64;
    end;

    TTapTicker = record
      Ticker: TsgcTraderTicker;
      StampMs: Int64;
    end;

    TSubscription = record
      Symbol: string;
      Stream: TsgcTraderStream;
      Interval: TsgcTraderInterval;
      Count: Integer;
      // DoSubscribe failed before the first instruments: sent again then
      Failed: Boolean;
      // the venue refused it with its instruments known (reported once):
      // never sent again, no stream for the silence watch
      Refused: Boolean;
    end;

    TPendingCandles = record
      Symbol: string;
      Interval: TsgcTraderInterval;
      EndTime: Int64;
      Count: Integer;
    end;

    // the conn error item of a channel reported last (see DoConnErrorTwin)
    TConnError = record
      Text: string;
      Ms: Int64;
    end;

    TTradeRing = class
    private
      FItems: TArray<TsgcTraderTrade>;
      FNext: Integer;
      FCount: Integer;
    public
      procedure Add(const aTrade: TsgcTraderTrade);
      function Copy(aMax: Integer): TArray<TsgcTraderTrade>;
      { True when one of the newest aDepth trades has aTradeId }
      function Contains(const aTradeId: string; aDepth: Integer): Boolean;
    end;

    TEngineThread = class(TThread)
    private
      FOwner: TsgcTraderBroker;
    protected
      procedure Execute; override;
    public
      constructor Create(aOwner: TsgcTraderBroker);
    end;

    TRestThread = class(TThread)
    private
      FOwner: TsgcTraderBroker;
      procedure DoAcquire(const aCosts: TArray<TsgcTraderRateCost>);
      procedure DoRun(const aJob: TsgcTraderRestJob; aClient: TObject);
    protected
      procedure Execute; override;
    public
      constructor Create(aOwner: TsgcTraderBroker);
    end;
  private
    FBrokerId: string;
    FProfile: string;
    FTimeSource: TsgcTraderTimeSource;
    FCapabilities: TsgcTraderBrokerCapabilities;
    FMaxClientOrderIdLen: Integer;
    FHasCredentials: Boolean;
    FRestThreads: Integer;
    FOrderTimeoutMs: Int64;
    FStaleAfterMs: Int64;
    FInstruments: TsgcTraderInstruments;
    FSession: TsgcTraderSession;
    FOrders: TsgcTraderOrderManager;
    FRisk: TsgcTraderRiskGuard;
    FRateLimiter: TsgcTraderRateLimiter;
    FClock: TsgcTraderClock;
    FRecorder: TsgcTraderRecorder;
    FOffline: Boolean;
    FRestFixtures: TsgcTraderRestFixtures;
    FActive: Integer;
    FStopping: Boolean;
    // queues
    FInbound: TsgcTraderQueue<TInbound>;
    FCommands: TsgcTraderQueue<TProc>;
    FEvents: TsgcTraderQueue<TsgcTraderBrokerEvent>;
    FWake: TEvent;
    FEngine: TEngineThread;
    FEngineThreadId: TThreadID;
    // REST pool
    FRestLock: TCriticalSection;
    FRestJobs: TQueue<TsgcTraderRestJob>;
    FRestSignal: TSemaphore;
    FRestStop: TEvent;
    FRestPool: TObjectList<TRestThread>;
    FRestPending: Integer;
    // coalescing, written by the engine worker and DrainEvents
    FCoalesceLock: TCriticalSection;
    FCoalesced: TDictionary<string, Boolean>;
    // stores, written by the engine worker, read under FStoreLock
    FStoreLock: TCriticalSection;
    FBooks: TObjectDictionary<string, TsgcTraderOrderBook>;
    FSeries: TObjectDictionary<string, TsgcTraderCandleSeries>;
    FTickers: TDictionary<string, TsgcTraderTicker>;
    FFundings: TDictionary<string, TsgcTraderFunding>;
    FPositions: TDictionary<string, TsgcTraderPosition>;
    FBalances: TDictionary<string, TsgcTraderBalance>;
    FTrades: TObjectDictionary<string, TTradeRing>;
    // engine worker only
    FBookSymbols: TDictionary<TObject, string>;
    FSubs: TDictionary<string, TSubscription>;
    // engine only: subscriptions and candle requests made before the first
    // instruments are sent again by ApplyInstruments
    FInstrumentsApplied: Boolean;
    FPendingCandles: TArray<TPendingCandles>;
    // the grace of the held subscriptions the first instruments did not
    // list ends then (DoHousekeeping), 0 for none
    FHeldDueMs: Int64;
    // the candle requests of those, sent after the grace for a symbol
    // still subscribed
    FHeldCandles: TArray<TPendingCandles>;
    // candle cache (not owned); engine only: per series key the version
    // last loaded or saved (the series this run uses), the series loaded
    // from the cache, and the next periodic write back
    FCandleCache: TsgcTraderCandleCache;
    FCandleSaved: TDictionary<string, Int64>;
    FCandleCached: TDictionary<string, Boolean>;
    FCandleSaveAt: UInt64;
    FDirty: TDictionary<string, TsgcTraderBrokerEvent>;
    FPendingReplace: TDictionary<string, TsgcTraderOrder>;
    FCancelOnAck: TDictionary<string, Boolean>;
    FHadPublic: Boolean;
    FPublicUp: Boolean;
    FPublicConnects: Integer;
    FStale: Boolean;
    FReconcileGen: Integer;
    // client order ids the reconcile of FReconcileQueryGen waits for
    FReconcileQueries: TDictionary<string, Boolean>;
    FReconcileQueryGen: Integer;
    FReconcileQuerySince: Int64;
    FReconcileQueryError: string;
    { set by KillSwitch, held until the user unlocks trading: every reconcile
      that completes meanwhile cancels the open orders it found }
    FKillSwitchActive: Boolean;
    FRateBlockedUntil: Int64;
    FMarketTap: TsgcTraderBroker;
    { market data tap, receiver side: per symbol the newest book copy and
      ticker posted by the source and not applied yet, and whether a ticker
      command is queued; under FTapLock }
    FTapLock: TCriticalSection;
    FTapBooks: TDictionary<string, TTapBook>;
    FTapTickers: TDictionary<string, TTapTicker>;
    FTapTickersQueued: Boolean;
    // engine only: stamp of the inbound (or forwarded tap) item being
    // handled, 0 otherwise
    FCurStampMs: Int64;
    // engine only: per inbound channel the conn error item reported last
    // and when (FClock.LocalNow), see DoConnErrorTwin
    FConnErrors: TDictionary<string, TConnError>;
    // under FCoalesceLock: per coalesce key the newest stamp not yet taken
    FRecvStamps: TDictionary<string, Int64>;
    // engine only (see Publish policy): per rate capped key its next slot
    // (sgcTraderMonoMs), the dirty events held for their slot (scratch of
    // DoPublish), when DoPublish is due next (0 none), events pushed since
    // the last OnEventsReady, and the timer of a held wait
    FPubSlots: TDictionary<string, Int64>;
    FHeld: TList<TPair<string, TsgcTraderBrokerEvent>>;
    FPublishDueMs: Int64;
    FEventsPushed: Boolean;
    FPublishTimer: THandle;
    FOnEventsReady: TProc;
    function GetActive: Boolean;
    function DoIsEngineThread: Boolean;
    procedure DoCheckEngine;
    procedure DoRunEngine(const aProc: TProc);
    procedure DoPushInbound(const aChannel: string; aRecvMs: Int64;
      const aRaw: string; aPrivate, aRecord: Boolean);
    procedure DoClearQueues;
    procedure DoEngineLoop;
    procedure DoProcessInbound(const aItem: TInbound);
    { engine only: True when aRaw is a conn error item that reports again
      the failure of the conn error item just reported on aChannel }
    function DoConnErrorTwin(const aChannel, aRaw: string): Boolean;
    procedure DoHousekeeping;
    procedure DoPublish(aNow: Int64);
    procedure DoSignalEvents;
    procedure DoEngineWait(aMs: Int64);
    function DoCoalesceKey(aKind: TsgcTraderBrokerEventKind;
      const aSymbol: string; aInterval: TsgcTraderInterval): string;
    procedure DoMarkDirty(aKind: TsgcTraderBrokerEventKind;
      const aSymbol: string; aInterval: TsgcTraderInterval; aVersion: Int64);
    procedure DoMessage(aKind: TsgcTraderBrokerEventKind;
      const aSymbol, aText: string);
    procedure DoPostError(const aText: string);
    procedure DoSessionEvent(const aReason: string);
    procedure DoRiskEvent(aKind: TsgcTraderBrokerEventKind;
      const aOrder: TsgcTraderOrder; const aReason: string);
    procedure DoOrderChanged(Sender: TObject; const aOrder: TsgcTraderOrder);
    procedure DoSessionChanged(Sender: TObject;
      aOld, aNew: TsgcTraderSessionState; const aReason: string);
    procedure DoBookNeedResync(Sender: TObject; const aReason: string);
    function DoFindBook(const aSymbol: string): TsgcTraderOrderBook;
    procedure DoEnsureBook(const aSymbol: string);
    function DoGetSeries(const aSymbol: string; aInterval: TsgcTraderInterval;
      aCreate: Boolean): TsgcTraderCandleSeries;
    function DoSubKey(const aSymbol: string; aStream: TsgcTraderStream;
      aInterval: TsgcTraderInterval): string;
    function DoReferencePrice(const aSymbol: string;
      const aInstrument: TsgcTraderInstrument): TsgcTraderDecimal;
    function DoRiskCheck(const aOrder: TsgcTraderOrder;
      aConfirmed: Boolean): Boolean;
    function DoCancelOrder(const aOrder: TsgcTraderOrder): Boolean;
    function DoPopRestJob(out aJob: TsgcTraderRestJob): Boolean;
    procedure DoStopRest;
    // engine worker commands
    procedure DoStartCmd;
    procedure DoSubscribeCmd(const aSymbol: string; aStreams: TsgcTraderStreams;
      aInterval: TsgcTraderInterval);
    procedure DoUnsubscribeCmd(const aSymbol: string;
      aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
    procedure DoResubscribeAll;
    function DoHasLiveSubs: Boolean;
    procedure DoSendHeldSub(const aKey: string; aSub: TSubscription);
    procedure DoSendHeld;
    procedure DoLoadCandleCache(const aSymbol: string;
      aInterval: TsgcTraderInterval);
    function DoCandleBackfillCount(const aSymbol: string;
      aInterval: TsgcTraderInterval; aEndTime: Int64; aCount: Integer): Integer;
    procedure DoSaveCandleCache(aSeries: TsgcTraderCandleSeries);
    procedure DoSaveCandleCaches;
    procedure DoCandleCacheTick;
    procedure DoRequestCandlesCmd(const aSymbol: string;
      aInterval: TsgcTraderInterval; aEndTime: Int64; aCount: Integer);
    procedure DoPlaceCmd(const aOrder: TsgcTraderOrder; aConfirmed: Boolean);
    procedure DoAmendCmd(const aClientOrderId, aNewClientOrderId: string;
      const aNewPrice, aNewQty: TsgcTraderDecimal);
    procedure DoCancelCmd(const aClientOrderId: string; aQuiet: Boolean);
    procedure DoCancelAllCmd(const aSymbol: string);
    { Session.ReconcileDone, then the kill switch sweep on a success }
    procedure DoReconcileDone(aSuccess: Boolean; const aReason: string);
    procedure DoSetLeverageCmd(const aSymbol: string; aLeverage: Integer);
    procedure DoSetMarginModeCmd(const aSymbol: string;
      aMode: TsgcTraderMarginMode);
    procedure DoPublicConnectedCmd;
    procedure DoPublicDisconnectedCmd;
    procedure DoPublicStaleCmd;
    { StaleAfterMs plus DoPublicKeepAliveMs }
    function DoPublicSilentAfterMs: Int64;
    procedure DoPrivateReadyCmd;
    procedure DoTapBook(const aSymbol: string; aStampMs: Int64);
    procedure DoTapTickers(const aTickers: TArray<TsgcTraderTicker>;
      const aStamps: TArray<Int64>);
    procedure DoReconcileQueryAnswer(const aClientOrderId, aFailure: string);
    procedure DoReconcileQueryDone(const aClientOrderId, aError: string);
  protected
    { adapter constructor: capabilities and the longest client order id the
      venue accepts (at least 16) }
    procedure SetCapabilities(aCapabilities: TsgcTraderBrokerCapabilities;
      aMaxClientOrderIdLen: Integer);
    { --- adapter methods, engine worker unless stated --- }
    procedure DoConnectPublic; virtual; abstract;
    procedure DoConnectPrivate; virtual; abstract;
    { at Stop, closes every connection }
    procedure DoDisconnect; virtual; abstract;
    { only the streams that became active (or inactive) for that symbol;
      aInterval applies to stCandles }
    procedure DoSubscribe(const aSymbol: string; aStreams: TsgcTraderStreams;
      aInterval: TsgcTraderInterval); virtual; abstract;
    procedure DoUnsubscribe(const aSymbol: string; aStreams: TsgcTraderStreams;
      aInterval: TsgcTraderInterval); virtual; abstract;
    { parses one inbound item and calls the Apply* / Notify* methods }
    procedure DoHandleMessage(const aChannel, aRaw: string; aRecvMs: Int64);
      virtual; abstract;
    { REST worker thread; the worker frees the object when it stops }
    function DoCreateRestClient: TObject; virtual; abstract;
    { REST job that ends with ApplyInstruments }
    procedure DoLoadInstruments; virtual; abstract;
    { REST job that ends with ApplyCandleHistory }
    procedure DoRequestCandles(const aSymbol: string;
      aInterval: TsgcTraderInterval; aEndTime: Int64; aCount: Integer);
      virtual; abstract;
    { REST jobs (open orders, positions, balances) that end with
      CompleteReconcile(aGeneration, ...) }
    procedure DoReconcile(aGeneration: Integer); virtual; abstract;
    { the order is registered (pending_new); WS order entry when the venue
      has it, else a REST job. The outcome comes back as ApplyOrderAck,
      ApplyOrderUpdate or ApplyOrderReject. }
    procedure DoSendOrder(const aOrder: TsgcTraderOrder); virtual; abstract;
    { True: the amend of aOrder goes to DoSendAmend; False: cancel and
      replace with a new client order id. Called from any thread; aOrder
      is empty for an unknown client order id. Default: bcAmend in
      Capabilities }
    function DoCanAmend(const aOrder: TsgcTraderOrder): Boolean; virtual;
    { only called when DoCanAmend; default raises EsgcTraderBroker }
    procedure DoSendAmend(const aOrder: TsgcTraderOrder;
      const aNewPrice, aNewQty: TsgcTraderDecimal); virtual;
    { the order is pending_cancel; a refusal comes back as
      ApplyCancelReject }
    procedure DoSendCancel(const aOrder: TsgcTraderOrder); virtual; abstract;
    { CancelAll and KillSwitch: True when the adapter sent one venue request
      for aOrders, the new and partially filled orders of aSymbol (every
      symbol when empty); default False, one DoSendCancel per order (see
      Adapter rules) }
    function DoSendCancelAll(const aSymbol: string;
      const aOrders: TArray<TsgcTraderOrder>): Boolean; virtual;
    { query by client order id of an unknown order; the answer comes back
      as ApplyOrderUpdate, ApplyOrderNotFound when the venue does not know
      the order or ApplyQueryFailed (see Adapter rules) }
    procedure DoQueryOrder(const aOrder: TsgcTraderOrder); virtual; abstract;
    { only called with bcLeverage; default raises EsgcTraderBroker }
    procedure DoSetLeverage(const aSymbol: string; aLeverage: Integer); virtual;
    { only called with bcMarginMode; default raises EsgcTraderBroker }
    procedure DoSetMarginMode(const aSymbol: string;
      aMode: TsgcTraderMarginMode); virtual;
    { sequence policy of the book of aSymbol; default bspNone }
    function DoSequencePolicy(const aSymbol: string)
      : TsgcTraderBookSeqPolicy; virtual;
    { tap broker (see Market data tap), engine worker: called after a
      forwarded trade or funding went into the stores; default nothing }
    procedure DoTapTrade(const aTrade: TsgcTraderTrade); virtual;
    procedure DoTapFunding(const aFunding: TsgcTraderFunding); virtual;
    { engine worker, end of every housekeeping tick; default nothing }
    procedure DoTick; virtual;
    { engine worker, SimulatePrivateDrop: closes the private connection the
      way a network loss does, so the adapter's own reconnect and reconcile
      follow; default nothing and False (no drop seam) }
    function DoDropPrivate: Boolean; virtual;
    { engine worker, housekeeping: the public channel is up and something is
      subscribed, but no public item came for StaleAfterMs plus
      DoPublicKeepAliveMs (a half open connection, a client that stopped
      delivering): closes the public connection(s) the way a network loss
      does, so the adapter's own reconnect follows, and answers True; the
      session then leaves Live with one "Market data stale" notice (see
      NotifyPublicStale) and comes back with NotifyPublicConnected and fresh
      data. Default False (no connection of its own): only the notice }
    function DoDropPublic: Boolean; virtual;
    { the longest time a quiet but alive public connection of the venue may
      deliver nothing (the interval of the heartbeat or ping whose answer
      reaches the engine), added to StaleAfterMs; default 0, for a venue
      with a heartbeat or a stream that pushes every few seconds }
    function DoPublicKeepAliveMs: Int64; virtual;
    { the book of aSymbol is out of sync: fetch or wait for a snapshot }
    procedure DoResyncBook(const aSymbol: string); virtual; abstract;
    { --- helpers, any thread --- }
    { runs aProc on the engine worker (ignored while not started) }
    procedure PostCommand(const aProc: TProc);
    procedure EnqueueRest(const aJob: TsgcTraderRestJob);
    { HTTP 429 / 418 with Retry-After (ms, <= 0 when absent): penalizes the
      limiter (418 as a ban) and blocks trading in the session for that
      time; other status codes are ignored }
    procedure PenalizeHttp(aStatus: Integer; aRetryAfterMs: Int64);
    function InboundPending: Integer;
    function CommandPending: Integer;
    { REST jobs queued or running }
    function RestPending: Integer;
    { bekError or bekInfo event (dropped when the event queue is full) }
    procedure ReportMessage(aKind: TsgcTraderBrokerEventKind;
      const aSymbol, aText: string);
    { REST worker, inside the Run of a job: RestFixtures(aKey) when
      RestFixtures is assigned, else aFetch(aClient) (see Adapter rules) }
    function FetchRest(aClient: TObject; const aKey: string;
      const aFetch: TsgcTraderRestFetch): string;
    { --- engine worker only --- }
    procedure ApplyInstruments(const aInstruments
      : array of TsgcTraderInstrument);
    procedure ApplyBookSnapshot(const aSymbol: string;
      const aBids, aAsks: array of TsgcTraderBookLevel; aSeq: Int64;
      aEventTime: Int64 = 0);
    procedure ApplyBookDelta(const aSymbol: string;
      const aBids, aAsks: array of TsgcTraderBookLevel;
      const aSeqInfo: TsgcTraderBookSeqInfo);
    procedure ApplyTrade(const aTrade: TsgcTraderTrade);
    procedure ApplyTicker(const aTicker: TsgcTraderTicker);
    procedure ApplyCandle(const aSymbol: string; aInterval: TsgcTraderInterval;
      const aCandle: TsgcTraderCandle);
    procedure ApplyCandleHistory(const aSymbol: string;
      aInterval: TsgcTraderInterval; const aCandles: array of TsgcTraderCandle);
    procedure ApplyOrderUpdate(const aOrder: TsgcTraderOrder);
    { the venue replaced the order on amend and answered a new exchange id
      for the open order aClientOrderId; the old id keeps resolving to it }
    procedure ApplyOrderExchangeId(const aClientOrderId,
      aExchangeOrderId: string);
    procedure ApplyOrderAck(const aClientOrderId, aExchangeOrderId: string;
      aTime: Int64);
    procedure ApplyOrderReject(const aClientOrderId, aReason: string);
    procedure ApplyCancelReject(const aClientOrderId, aReason: string);
    { answer of DoQueryOrder, the venue does not know the order: rejected
      when it was never acknowledged, else canceled with its filled
      quantity }
    procedure ApplyOrderNotFound(const aClientOrderId, aReason: string);
    { answer of DoQueryOrder, the query failed: the order stays unknown and
      a reconcile waiting for it fails }
    procedure ApplyQueryFailed(const aClientOrderId, aReason: string);
    procedure ApplyFill(const aFill: TsgcTraderFill);
    { a zero quantity removes the position }
    procedure ApplyPosition(const aPosition: TsgcTraderPosition);
    procedure ApplyBalance(const aBalance: TsgcTraderBalance);
    procedure ApplyFunding(const aFunding: TsgcTraderFunding);
    procedure CompleteReconcile(aGeneration: Integer; aSuccess: Boolean;
      const aOpenOrders: array of TsgcTraderOrder;
      const aPositions: array of TsgcTraderPosition;
      const aBalances: array of TsgcTraderBalance; const aReason: string = '');
    { --- session notifications, any thread --- }
    procedure NotifyPublicConnected;
    procedure NotifyPublicDisconnected;
    procedure NotifyPrivateConnected;
    { informational (bekInfo): the session state only moves on
      NotifyPrivateReady, auth accepted and private channels confirmed }
    procedure NotifyAuthenticated;
    procedure NotifyPrivateReady;
    procedure NotifyPrivateDisconnected;
    procedure NotifyAuthFailed(const aReason: string);
    { a public connection of the adapter is up but delivered nothing for
      longer than its threshold: reports "Market data stale" as the
      housekeeping does and takes the public channel down as
      NotifyPublicDisconnected does (the session leaves Live, the books
      reset); the adapter reconnects it, its NotifyPublicConnected is the
      recovery }
    procedure NotifyPublicStale;
    { a second public connection of the adapter (one the books do not use)
      delivers nothing: Session.PublicDegraded, so the session is Degraded
      with aReason in its block reason while the books stay;
      NotifyPublicRestored, at its next data, is the recovery; a paper
      broker on this market data reports both too }
    procedure NotifyPublicDegraded(const aReason: string);
    procedure NotifyPublicRestored;
    { liveness and latency sample (aExchangeTimeMs > 0); the engine already
      records liveness for every batch with a public item; a paper broker on
      this market data (MarketTap) takes the liveness too, so the pong or
      heartbeat of a quiet connection keeps it Live }
    procedure NotifyPublicMessage(aExchangeTimeMs: Int64);
    procedure NotifyServerTime(aLocalSendMs, aServerMs, aLocalRecvMs: Int64);
  public
    { aTimeSource nil uses sgcTraderUtcNowMs; it drives Clock, Session,
      Orders, Risk, RateLimiter and the books }
    constructor Create(const aBrokerId, aProfile: string;
      const aTimeSource: TsgcTraderTimeSource = nil);
    destructor Destroy; override;
    procedure Start; virtual;
    procedure Stop; virtual;
    procedure PushInbound(const aChannel: string; aRecvMs: Int64;
      const aRaw: string; aPrivate: Boolean);
    procedure PushReplay(const aRecord: TsgcTraderReplayRecord);
    { reference counted per symbol, stream and (stCandles) interval }
    procedure Subscribe(const aSymbol: string; aStreams: TsgcTraderStreams;
      aInterval: TsgcTraderInterval = ti1m);
    procedure Unsubscribe(const aSymbol: string; aStreams: TsgcTraderStreams;
      aInterval: TsgcTraderInterval = ti1m);
    { aCount candles up to aEndTime (ms), merged into Candles() }
    procedure RequestCandles(const aSymbol: string;
      aInterval: TsgcTraderInterval; aEndTime: Int64; aCount: Integer);
    { returns the client order id (assigned when empty) at once }
    function PlaceOrder(const aOrder: TsgcTraderOrder;
      aConfirmed: Boolean = False): string;
    { returns the client order id of the resulting order: the same one with
      a native amend (DoCanAmend), a new one for cancel and replace }
    function AmendOrder(const aClientOrderId: string;
      const aNewPrice, aNewQty: TsgcTraderDecimal): string;
    procedure CancelOrder(const aClientOrderId: string);
    procedure CancelAll(const aSymbol: string = '');
    procedure SetLeverage(const aSymbol: string; aLeverage: Integer);
    { isolated or cross margin of aSymbol (bcMarginMode, see Adapter rules) }
    procedure SetMarginMode(const aSymbol: string; aMode: TsgcTraderMarginMode);
    { Risk.LockTrading at once, then CancelAll }
    procedure KillSwitch;
    function DrainEvents(var aEvents: TArray<TsgcTraderBrokerEvent>;
      aMax: Integer = 1000): Integer;
    { thread safe stores, nil until subscribed (or requested); they live
      until the broker is destroyed }
    function Book(const aSymbol: string): TsgcTraderOrderBook;
    function Candles(const aSymbol: string; aInterval: TsgcTraderInterval)
      : TsgcTraderCandleSeries;
    { snapshots (copies) }
    function TryGetTicker(const aSymbol: string;
      out aTicker: TsgcTraderTicker): Boolean;
    function TryGetFunding(const aSymbol: string;
      out aFunding: TsgcTraderFunding): Boolean;
    function Positions: TArray<TsgcTraderPosition>;
    function Balances: TArray<TsgcTraderBalance>;
    { newest first, at most aMax (and CS_SGCTRADER_BROKER_TRADES_SIZE) }
    function RecentTrades(const aSymbol: string; aMax: Integer = 100)
      : TArray<TsgcTraderTrade>;
    property BrokerId: string read FBrokerId;
    property Profile: string read FProfile;
    { the order types the broker can send (or simulate); ApplyInstruments
      keeps only these in TsgcTraderInstrument.OrderKinds and uses them when
      the venue does not report the types of an instrument. Every type here }
    function SupportedOrderKinds: TsgcTraderOrderKinds; virtual;
    property Capabilities: TsgcTraderBrokerCapabilities read FCapabilities;
    property MaxClientOrderIdLen: Integer read FMaxClientOrderIdLen;
    property HasCredentials: Boolean read FHasCredentials write FHasCredentials;
    property RestThreads: Integer read FRestThreads write FRestThreads;
    property OrderTimeoutMs: Int64 read FOrderTimeoutMs write FOrderTimeoutMs;
    property StaleAfterMs: Int64 read FStaleAfterMs write FStaleAfterMs;
    { see DoPublicKeepAliveMs }
    property PublicKeepAliveMs: Int64 read DoPublicKeepAliveMs;
    property Instruments: TsgcTraderInstruments read FInstruments;
    property Session: TsgcTraderSession read FSession;
    { E2E and chaos seam, never called from the engine worker: posts
      DoDropPrivate to the engine worker and waits up to aTimeoutMs for its
      answer. False when the broker is not started, the adapter has no drop,
      its private side is not connected or the wait timed out, so the caller
      can SKIP }
    function SimulatePrivateDrop(aTimeoutMs: Cardinal = 5000): Boolean;
    property Orders: TsgcTraderOrderManager read FOrders;
    property Risk: TsgcTraderRiskGuard read FRisk;
    property RateLimiter: TsgcTraderRateLimiter read FRateLimiter;
    property Clock: TsgcTraderClock read FClock;
    { not owned; set before Start, kept open until after Stop }
    property Recorder: TsgcTraderRecorder read FRecorder write FRecorder;
    { set before Start: no DoConnectPublic and no DoConnectPrivate, the
      traffic comes from PushReplay }
    property Offline: Boolean read FOffline write FOffline;
    { set before Start: answers every FetchRest instead of the network }
    property RestFixtures: TsgcTraderRestFixtures read FRestFixtures
      write FRestFixtures;
    { not owned; set before Start: the public items of this broker are also
      forwarded to that broker (see Market data tap) }
    { any thread, for the hub when it publishes a snapshot (see Receive
      stamp): the newest receive stamp (sgcTraderMonoMs) of the inbound items
      that changed the data of aKind and aSymbol (and aInterval for
      bekCandles, ignored for the other kinds) since the previous call,
      then reset; 0 when none }
    function TakeRecvStamp(aKind: TsgcTraderBrokerEventKind;
      const aSymbol: string; aInterval: TsgcTraderInterval): Int64;
    property MarketTap: TsgcTraderBroker read FMarketTap write FMarketTap;
    { set before Start (see Publish policy): called on the engine worker
      after a round or a private item that pushed events; keep it short and
      never blocking, for example set the event the consumer waits on }
    property OnEventsReady: TProc read FOnEventsReady write FOnEventsReady;
    { not owned; set before Start: a candle series is loaded from it when it
      is first subscribed or requested, and written back (on the cache
      writer thread) on unsubscribe, every few minutes and at Stop }
    property CandleCache: TsgcTraderCandleCache read FCandleCache
      write FCandleCache;
    property Active: Boolean read GetActive;
  end;

  { the conn item of an exception of a socket: a graceful close of the
    peer (EIdConnClosedGracefully: the class decides, not the text; or the
    plain EIdSilentException with the graceful text that the SChannel TLS
    handler raises when the peer closes the TLS session) gets
    aClosed, the OnDisconnect that follows reports the disconnect; every
    other exception gets aError; nil is a failed connect }
function sgcTraderSocketExceptionItem(E: Exception;
  const aError, aClosed: string): string;

implementation

uses
  // sgc
  sgcWebSocket_Client_Base, sgcTrader_Crash,
{$IFDEF SGC_INDY}sgcIdException, sgcIdResourceStrings{$ELSE}IdException,
  IdResourceStrings{$ENDIF};

const
  CS_COALESCED = [bekTicker, bekBookChanged, bekTrades, bekCandles, bekPosition,
    bekBalance];
  CS_NO_INTERVAL = Low(TsgcTraderInterval);
  CS_INBOUND_BATCH = 512;
  { the conn error item of every venue adapter starts with this: its sink
    pushes it from OnError and, through sgcTraderSocketExceptionItem, from
    OnException }
  CS_CONN_ERROR = 'error ';
  { an OnException and the OnError that report one failure of a connection
    (sgcWebSockets #3256: a write to a peer that closed it) are this close
    on the broker clock }
  CS_CONN_ERROR_TWIN_MS = 1000;
  CS_COMMAND_BATCH = 256;
  // market data kinds rate capped per coalesce key (see Publish policy)
  CS_PUBLISH_CAPPED = [bekTicker, bekBookChanged, bekTrades, bekCandles];
{$IFDEF MSWINDOWS}
  CS_CREATE_WAITABLE_TIMER_HIGH_RESOLUTION = $00000002;
  CS_TIMER_ALL_ACCESS = $001F0003;

function DoCreateWaitableTimerExW(aAttributes: Pointer; aName: PWideChar;
  aFlags, aAccess: Cardinal): THandle; stdcall;
  external 'kernel32.dll' name 'CreateWaitableTimerExW';
function DoCreateWaitableTimerW(aAttributes: Pointer; aManualReset: LongBool;
  aName: PWideChar): THandle; stdcall;
  external 'kernel32.dll' name 'CreateWaitableTimerW';
function DoSetWaitableTimer(aTimer: THandle; var aDueTime: Int64;
  aPeriod: Integer; aRoutine, aArgument: Pointer; aResume: LongBool): LongBool;
  stdcall; external 'kernel32.dll' name 'SetWaitableTimer';
function DoCancelWaitableTimer(aTimer: THandle): LongBool; stdcall;
  external 'kernel32.dll' name 'CancelWaitableTimer';
function DoWaitForMultipleObjects(aCount: Cardinal; aHandles: Pointer;
  aWaitAll: LongBool; aMilliseconds: Cardinal): Cardinal; stdcall;
  external 'kernel32.dll' name 'WaitForMultipleObjects';
function DoCloseHandle(aHandle: THandle): LongBool; stdcall;
  external 'kernel32.dll' name 'CloseHandle';
{$ENDIF}
{ TsgcTraderRestJob }

class function TsgcTraderRestJob.Create(const aCosts
  : array of TsgcTraderRateCost; const aRun: TsgcTraderRestRun;
  const aOnError: TsgcTraderRestError): TsgcTraderRestJob;
var
  i: Integer;
begin
  SetLength(Result.Costs, Length(aCosts));
  for i := 0 to High(aCosts) do
    Result.Costs[i] := aCosts[i];
  Result.Run := aRun;
  Result.OnError := aOnError;
end;

{ TsgcTraderBroker.TTradeRing }

procedure TsgcTraderBroker.TTradeRing.Add(const aTrade: TsgcTraderTrade);
begin
  if Length(FItems) = 0 then
    SetLength(FItems, CS_SGCTRADER_BROKER_TRADES_SIZE);
  FItems[FNext] := aTrade;
  FNext := (FNext + 1) mod Length(FItems);
  if FCount < Length(FItems) then
    Inc(FCount);
end;

function TsgcTraderBroker.TTradeRing.Contains(const aTradeId: string;
  aDepth: Integer): Boolean;
var
  i, n, vIndex: Integer;
begin
  Result := False;
  n := FCount;
  if aDepth < n then
    n := aDepth;
  vIndex := FNext;
  for i := 1 to n do
  begin
    Dec(vIndex);
    if vIndex < 0 then
      vIndex := Length(FItems) - 1;
    if FItems[vIndex].TradeId = aTradeId then
      Exit(True);
  end;
end;

function TsgcTraderBroker.TTradeRing.Copy(aMax: Integer)
  : TArray<TsgcTraderTrade>;
var
  i, n, vIndex: Integer;
begin
  n := FCount;
  if (aMax > 0) and (aMax < n) then
    n := aMax;
  SetLength(Result, n);
  vIndex := FNext;
  for i := 0 to n - 1 do
  begin
    Dec(vIndex);
    if vIndex < 0 then
      vIndex := Length(FItems) - 1;
    Result[i] := FItems[vIndex];
  end;
end;

{ TsgcTraderBroker.TEngineThread }

function sgcTraderSocketExceptionItem(E: Exception;
  const aError, aClosed: string): string;
begin
  if E = nil then
    Result := aError + 'connection failed'
  else if (E is EIdConnClosedGracefully) or
    ((E.ClassType = EIdSilentException) and
    (E.Message = RSConnectionClosedGracefully)) then
    Result := aClosed + E.Message
  else
    Result := aError + E.Message;
end;

constructor TsgcTraderBroker.TEngineThread.Create(aOwner: TsgcTraderBroker);
begin
  FOwner := aOwner;
  inherited Create(False);
end;

procedure TsgcTraderBroker.TEngineThread.Execute;
begin
  FOwner.FEngineThreadId := ThreadID;
  try
    // the engine worker owns every broker store: an exception that leaves
    // the loop is reported and the loop resumes, the thread never ends
    // silently
    while not FOwner.FStopping do
      try
        FOwner.DoEngineLoop;
      except
        on E: Exception do
        begin
          sgcTraderReportException(E, FOwner.ClassName + ' engine worker');
          FOwner.DoMessage(bekError, '', 'Engine: ' + E.Message);
        end;
      end;
  finally
    try
      FOwner.DoDisconnect;
    except
      // stopping: nothing left to report to
    end;
  end;
end;

{ TsgcTraderBroker.TRestThread }

constructor TsgcTraderBroker.TRestThread.Create(aOwner: TsgcTraderBroker);
begin
  FOwner := aOwner;
  inherited Create(False);
end;

procedure TsgcTraderBroker.TRestThread.DoAcquire(const aCosts
  : TArray<TsgcTraderRateCost>);
var
  vWait: Integer;
  vDeadline: UInt64;
begin
  vDeadline := TThread.GetTickCount64 + CS_SGCTRADER_BROKER_ACQUIRE_TIMEOUT_MS;
  while not FOwner.FRateLimiter.TryAcquire(aCosts, vWait) do
  begin
    if vWait < 0 then
      raise EsgcTraderBroker.Create('Request cost above the rate limit');
    if TThread.GetTickCount64 >= vDeadline then
      raise EsgcTraderBroker.Create('Rate limit wait timed out');
    if vWait > 50 then
      vWait := 50
    else if vWait < 1 then
      vWait := 1;
    if FOwner.FRestStop.WaitFor(vWait) = wrSignaled then
      raise EsgcTraderBroker.Create(CS_SGCTRADER_BROKER_STOPPED);
  end;
end;

procedure TsgcTraderBroker.TRestThread.DoRun(const aJob: TsgcTraderRestJob;
  aClient: TObject);
begin
  try
    if Length(aJob.Costs) > 0 then
      DoAcquire(aJob.Costs);
    if Assigned(aJob.Run) then
      aJob.Run(aClient);
  except
    on E: Exception do
    begin
      if Assigned(aJob.OnError) then
      begin
        try
          aJob.OnError(E);
        except
          on E2: Exception do
            FOwner.DoPostError('REST error handler: ' + E2.Message);
        end;
      end
      else
        FOwner.DoPostError(E.Message);
    end;
  end;
end;

procedure TsgcTraderBroker.TRestThread.Execute;
var
  vClient: TObject;
  vJob: TsgcTraderRestJob;
begin
  vClient := nil;
  try
    try
      vClient := FOwner.DoCreateRestClient;
    except
      on E: Exception do
        FOwner.DoPostError('REST client: ' + E.Message);
    end;
    try
      while not Terminated do
      begin
        if FOwner.FRestSignal.WaitFor(CS_SGCTRADER_BROKER_TICK_MS) <> wrSignaled
        then
          Continue;
        if Terminated then
          Break;
        if FOwner.DoPopRestJob(vJob) then
        begin
          try
            DoRun(vJob, vClient);
          finally
            vJob := Default (TsgcTraderRestJob);
            TInterlocked.Decrement(FOwner.FRestPending);
          end;
        end;
      end;
    except
      // DoRun catches the job errors: this one ends the worker, never silently
      on E: Exception do
        sgcTraderReportException(E, FOwner.ClassName + ' REST worker');
    end;
  finally
    vClient.Free;
  end;
end;

{ EsgcTraderBrokerHttp }

constructor EsgcTraderBrokerHttp.Create(aStatus: Integer; aRetryAfterMs: Int64;
  const aBody: string);
begin
  if aBody <> '' then
    inherited CreateFmt('HTTP %d: %s', [aStatus, aBody])
  else
    inherited CreateFmt('HTTP %d', [aStatus]);
  FStatus := aStatus;
  FRetryAfterMs := aRetryAfterMs;
  FBody := aBody;
end;

{ TsgcTraderBroker }

constructor TsgcTraderBroker.Create(const aBrokerId, aProfile: string;
  const aTimeSource: TsgcTraderTimeSource);
begin
  inherited Create;
  FBrokerId := aBrokerId;
  FProfile := aProfile;
  if Assigned(aTimeSource) then
    FTimeSource := aTimeSource
  else
    FTimeSource := function: Int64 begin Result := sgcTraderUtcNowMs;
end;
FMaxClientOrderIdLen := CS_SGCTRADER_ORDERID_MIN_LEN;
FRestThreads := CS_SGCTRADER_BROKER_REST_THREADS;
FOrderTimeoutMs := CS_SGCTRADER_ORDER_TIMEOUT_MS;
FStaleAfterMs := CS_SGCTRADER_BROKER_STALE_MS;
FInstruments := TsgcTraderInstruments.Create;
FClock := TsgcTraderClock.Create(FTimeSource);
FSession := TsgcTraderSession.Create(FTimeSource);
FSession.OnStateChanged := DoSessionChanged;
FOrders := TsgcTraderOrderManager.Create(FTimeSource);
FOrders.OnOrderChanged := DoOrderChanged;
FRisk := TsgcTraderRiskGuard.Create(FTimeSource);
FRateLimiter := TsgcTraderRateLimiter.Create(FTimeSource);
FInbound := TsgcTraderQueue<TInbound>.Create;
FCommands := TsgcTraderQueue<TProc>.Create;
FEvents := TsgcTraderQueue<TsgcTraderBrokerEvent>.Create;
FWake := TEvent.Create(nil, False, False, '');
FRestLock := TCriticalSection.Create;
FRestJobs := TQueue<TsgcTraderRestJob>.Create;
FRestSignal := TSemaphore.Create(nil, 0, MaxInt, '');
FRestStop := TEvent.Create(nil, True, False, '');
// a REST job waiting in RateLimiter.Acquire ends when the broker stops
FRateLimiter.CancelEvent := FRestStop;
FRestPool := TObjectList<TRestThread>.Create(True);
FCoalesceLock := TCriticalSection.Create;
FCoalesced := TDictionary<string, Boolean>.Create;
FRecvStamps := TDictionary<string, Int64>.Create;
FConnErrors := TDictionary<string, TConnError>.Create;
FTapLock := TCriticalSection.Create;
FTapBooks := TDictionary<string, TTapBook>.Create;
FTapTickers := TDictionary<string, TTapTicker>.Create;
FStoreLock := TCriticalSection.Create;
FBooks := TObjectDictionary<string, TsgcTraderOrderBook>.Create([doOwnsValues]);
FSeries := TObjectDictionary<string, TsgcTraderCandleSeries>.Create
  ([doOwnsValues]);
FTickers := TDictionary<string, TsgcTraderTicker>.Create;
FFundings := TDictionary<string, TsgcTraderFunding>.Create;
FCandleSaved := TDictionary<string, Int64>.Create;
FCandleCached := TDictionary<string, Boolean>.Create;
FPositions := TDictionary<string, TsgcTraderPosition>.Create;
FBalances := TDictionary<string, TsgcTraderBalance>.Create;
FTrades := TObjectDictionary<string, TTradeRing>.Create([doOwnsValues]);
FBookSymbols := TDictionary<TObject, string>.Create;
FSubs := TDictionary<string, TSubscription>.Create;
FDirty := TDictionary<string, TsgcTraderBrokerEvent>.Create;
FPubSlots := TDictionary<string, Int64>.Create;
FHeld := TList < TPair < string, TsgcTraderBrokerEvent >>.Create;
FPendingReplace := TDictionary<string, TsgcTraderOrder>.Create;
FCancelOnAck := TDictionary<string, Boolean>.Create;
FReconcileQueries := TDictionary<string, Boolean>.Create;
end;

destructor TsgcTraderBroker.Destroy;
begin
  Stop;
  FOrders.OnOrderChanged := nil;
  FSession.OnStateChanged := nil;
  FCancelOnAck.Free;
  FReconcileQueries.Free;
  FPendingReplace.Free;
  FDirty.Free;
  FHeld.Free;
  FPubSlots.Free;
  FSubs.Free;
  FCandleSaved.Free;
  FCandleCached.Free;
  FBookSymbols.Free;
  FTrades.Free;
  FBalances.Free;
  FPositions.Free;
  FFundings.Free;
  FTickers.Free;
  FSeries.Free;
  FBooks.Free;
  FStoreLock.Free;
  FreeAndNil(FRecvStamps);
  FreeAndNil(FConnErrors);
  FreeAndNil(FTapTickers);
  FreeAndNil(FTapBooks);
  FreeAndNil(FTapLock);
  FCoalesced.Free;
  FCoalesceLock.Free;
  FRestPool.Free;
  FRateLimiter.CancelEvent := nil;
  FRestStop.Free;
  FRestSignal.Free;
  FRestJobs.Free;
  FRestLock.Free;
  FWake.Free;
  FEvents.Free;
  FCommands.Free;
  FInbound.Free;
  FRateLimiter.Free;
  FRisk.Free;
  FOrders.Free;
  FSession.Free;
  FClock.Free;
  FInstruments.Free;
  inherited;
end;

function TsgcTraderBroker.GetActive: Boolean;
begin
  Result := TInterlocked.CompareExchange(FActive, 0, 0) <> 0;
end;

procedure TsgcTraderBroker.SetCapabilities(aCapabilities
  : TsgcTraderBrokerCapabilities; aMaxClientOrderIdLen: Integer);
begin
  FCapabilities := aCapabilities;
  if aMaxClientOrderIdLen < CS_SGCTRADER_ORDERID_MIN_LEN then
    raise EsgcTraderBroker.CreateFmt('MaxClientOrderIdLen must be at least %d',
      [CS_SGCTRADER_ORDERID_MIN_LEN]);
  FMaxClientOrderIdLen := aMaxClientOrderIdLen;
end;

function TsgcTraderBroker.DoIsEngineThread: Boolean;
begin
  Result := (FEngine <> nil) and (TThread.Current.ThreadID = FEngineThreadId);
end;

procedure TsgcTraderBroker.DoCheckEngine;
begin
  if TThread.Current.ThreadID <> FEngineThreadId then
    raise EsgcTraderBroker.Create
      ('Broker stores are written on the engine worker only');
end;

procedure TsgcTraderBroker.DoRunEngine(const aProc: TProc);
begin
  if DoIsEngineThread then
    aProc()
  else
    PostCommand(aProc);
end;

procedure TsgcTraderBroker.DoSendAmend(const aOrder: TsgcTraderOrder;
  const aNewPrice, aNewQty: TsgcTraderDecimal);
begin
  raise EsgcTraderBroker.Create('Amend is not supported by ' + FBrokerId);
end;

procedure TsgcTraderBroker.DoSetLeverage(const aSymbol: string;
  aLeverage: Integer);
begin
  raise EsgcTraderBroker.Create('Leverage is not supported by ' + FBrokerId);
end;

procedure TsgcTraderBroker.DoSetMarginMode(const aSymbol: string;
  aMode: TsgcTraderMarginMode);
begin
  raise EsgcTraderBroker.Create('Margin mode is not supported by ' + FBrokerId);
end;

function TsgcTraderBroker.DoSequencePolicy(const aSymbol: string)
  : TsgcTraderBookSeqPolicy;
begin
  Result := bspNone;
end;

procedure TsgcTraderBroker.DoTapTrade(const aTrade: TsgcTraderTrade);
begin
end;

function TsgcTraderBroker.DoSendCancelAll(const aSymbol: string;
  const aOrders: TArray<TsgcTraderOrder>): Boolean;
begin
  Result := False;
end;

procedure TsgcTraderBroker.DoTapFunding(const aFunding: TsgcTraderFunding);
begin
end;

procedure TsgcTraderBroker.DoTick;
begin
end;

function TsgcTraderBroker.DoDropPublic: Boolean;
begin
  Result := False;
end;

function TsgcTraderBroker.DoPublicKeepAliveMs: Int64;
begin
  Result := 0;
end;

function TsgcTraderBroker.DoPublicSilentAfterMs: Int64;
var
  vKeepAlive: Int64;
begin
  vKeepAlive := DoPublicKeepAliveMs;
  // ... a threshold that never fires (tests) stays so
  if FStaleAfterMs > High(Int64) - vKeepAlive then
    Result := FStaleAfterMs
  else
    Result := FStaleAfterMs + vKeepAlive;
end;

type
  { the answer of DoDropPrivate, alive until both sides let it go }
  TsgcTraderDropWait = class(TInterfacedObject)
  public
    Event: TEvent;
    Dropped: Boolean;
    constructor Create;
    destructor Destroy; override;
  end;

constructor TsgcTraderDropWait.Create;
begin
  inherited Create;
  Event := TEvent.Create(nil, True, False, '');
end;

destructor TsgcTraderDropWait.Destroy;
begin
  Event.Free;
  inherited;
end;

function TsgcTraderBroker.DoDropPrivate: Boolean;
begin
  Result := False;
end;

function TsgcTraderBroker.SimulatePrivateDrop(aTimeoutMs: Cardinal): Boolean;
var
  oWait: TsgcTraderDropWait;
  vRef: IInterface;
begin
  Result := False;
  if not Active then
    Exit;
  oWait := TsgcTraderDropWait.Create;
  vRef := oWait;
  PostCommand(procedure
    begin
      try
        if vRef <> nil then
          oWait.Dropped := DoDropPrivate;
      finally
        oWait.Event.SetEvent;
      end;
    end);
  if oWait.Event.WaitFor(aTimeoutMs) = wrSignaled then
    Result := oWait.Dropped;
end;

procedure TsgcTraderBroker.ReportMessage(aKind: TsgcTraderBrokerEventKind;
const aSymbol, aText: string);
begin
  DoMessage(aKind, aSymbol, aText);
end;

procedure TsgcTraderBroker.DoTapBook(const aSymbol: string; aStampMs: Int64);
var
  vTap: TsgcTraderBroker;
  vBook: TsgcTraderOrderBook;
  vItem, vOld: TTapBook;
  vSymbol: string;
  vPost: Boolean;
begin
  vBook := DoFindBook(aSymbol);
  if vBook = nil then
    Exit;
  vTap := FMarketTap;
  if not vTap.GetActive then
    Exit;
  vSymbol := aSymbol;
  vItem.StampMs := aStampMs;
  vItem.Valid := vBook.GetTop(0, vItem.Bids, vItem.Asks, vItem.Version);
  // one copy per symbol waits on the tap: a newer copy replaces the one not
  // applied yet and keeps the newest stamp, the queued command applies it
  vTap.FTapLock.Enter;
  try
    vPost := not vTap.FTapBooks.TryGetValue(vSymbol, vOld);
    if (not vPost) and (vOld.StampMs > vItem.StampMs) then
      vItem.StampMs := vOld.StampMs;
    vTap.FTapBooks.AddOrSetValue(vSymbol, vItem);
  finally
    vTap.FTapLock.Leave;
  end;
  if vPost then
    vTap.PostCommand(procedure
      var
        vTarget: TsgcTraderOrderBook;
        vNewest: TTapBook;
      begin
        vTap.FTapLock.Enter;
        try
          if not vTap.FTapBooks.TryGetValue(vSymbol, vNewest) then
            Exit;
          vTap.FTapBooks.Remove(vSymbol);
        finally
          vTap.FTapLock.Leave;
        end;
        vTarget := vTap.DoFindBook(vSymbol);
        if vTarget = nil then
          Exit;
        if vNewest.Valid then
          vTarget.ApplySnapshot(vNewest.Bids, vNewest.Asks, vNewest.Version)
        else
          vTarget.ResetForResync;
        vTap.FCurStampMs := vNewest.StampMs;
        try
          vTap.DoMarkDirty(bekBookChanged, vSymbol, CS_NO_INTERVAL,
            vTarget.Version);
        finally
          vTap.FCurStampMs := 0;
        end;
      end);
end;

procedure TsgcTraderBroker.DoTapTickers(const aTickers
  : TArray<TsgcTraderTicker>; const aStamps: TArray<Int64>);
var
  vTap: TsgcTraderBroker;
  vItem, vOld: TTapTicker;
  vPost: Boolean;
  i: Integer;
begin
  vTap := FMarketTap;
  if not vTap.GetActive then
    Exit;
  // the newest ticker per symbol waits on the tap with its newest stamp; one
  // command is queued at a time and applies all of them
  vTap.FTapLock.Enter;
  try
    for i := 0 to High(aTickers) do
    begin
      vItem.Ticker := aTickers[i];
      vItem.StampMs := aStamps[i];
      if vTap.FTapTickers.TryGetValue(aTickers[i].Symbol, vOld) and
        (vOld.StampMs > vItem.StampMs) then
        vItem.StampMs := vOld.StampMs;
      vTap.FTapTickers.AddOrSetValue(aTickers[i].Symbol, vItem);
    end;
    vPost := not vTap.FTapTickersQueued;
    vTap.FTapTickersQueued := True;
  finally
    vTap.FTapLock.Leave;
  end;
  if vPost then
    vTap.PostCommand(procedure
      var
        vItems: TArray<TTapTicker>;
        j: Integer;
      begin
        vTap.FTapLock.Enter;
        try
          vItems := vTap.FTapTickers.Values.ToArray;
          vTap.FTapTickers.Clear;
          vTap.FTapTickersQueued := False;
        finally
          vTap.FTapLock.Leave;
        end;
        for j := 0 to High(vItems) do
        begin
          vTap.FCurStampMs := vItems[j].StampMs;
          try
            vTap.ApplyTicker(vItems[j].Ticker);
          finally
            vTap.FCurStampMs := 0;
          end;
        end;
      end);
end;

procedure TsgcTraderBroker.PostCommand(const aProc: TProc);
begin
  if (not Assigned(aProc)) or (not GetActive) then
    Exit;
  FCommands.Push(aProc, True);
  FWake.SetEvent;
end;

procedure TsgcTraderBroker.EnqueueRest(const aJob: TsgcTraderRestJob);
begin
  if not GetActive then
    Exit;
  FRestLock.Enter;
  try
    FRestJobs.Enqueue(aJob);
    TInterlocked.Increment(FRestPending);
  finally
    FRestLock.Leave;
  end;
  FRestSignal.Release;
end;

function TsgcTraderBroker.DoPopRestJob(out aJob: TsgcTraderRestJob): Boolean;
begin
  FRestLock.Enter;
  try
    Result := FRestJobs.Count > 0;
    if Result then
      aJob := FRestJobs.Dequeue;
  finally
    FRestLock.Leave;
  end;
end;

procedure TsgcTraderBroker.PenalizeHttp(aStatus: Integer; aRetryAfterMs: Int64);
var
  vMs, vUntil, vOld: Int64;
  vText: string;
begin
  if (aStatus <> 429) and (aStatus <> 418) then
    Exit;
  vMs := aRetryAfterMs;
  if vMs <= 0 then
  begin
    if aStatus = 418 then
      vMs := CS_SGCTRADER_BROKER_RETRY_418_MS
    else
      vMs := CS_SGCTRADER_BROKER_RETRY_429_MS;
  end;
  FRateLimiter.PenalizeFor(vMs, aStatus = 418);
  vUntil := FClock.LocalNow + vMs;
  FSession.RateBlocked(vUntil);
  repeat
    vOld := TInterlocked.Read(FRateBlockedUntil);
    if vOld >= vUntil then
      Break;
  until TInterlocked.CompareExchange(FRateBlockedUntil, vUntil, vOld) = vOld;
  vText := Format('HTTP %d: requests blocked for %d ms', [aStatus, vMs]);
  PostCommand(procedure
    begin
      DoSessionEvent(vText);
    end);
end;

function TsgcTraderBroker.InboundPending: Integer;
begin
  Result := FInbound.Count;
end;

function TsgcTraderBroker.CommandPending: Integer;
begin
  Result := FCommands.Count;
end;

function TsgcTraderBroker.FetchRest(aClient: TObject; const aKey: string;
const aFetch: TsgcTraderRestFetch): string;
begin
  if Assigned(FRestFixtures) then
    Result := FRestFixtures(aKey)
  else if Assigned(aFetch) then
    Result := aFetch(aClient)
  else
    raise EsgcTraderBroker.Create('No REST request for ' + aKey);
end;

function TsgcTraderBroker.RestPending: Integer;
begin
  Result := TInterlocked.CompareExchange(FRestPending, 0, 0);
end;

procedure TsgcTraderBroker.DoStopRest;
var
  i, n: Integer;
begin
  FRestStop.SetEvent;
  for i := 0 to FRestPool.Count - 1 do
    FRestPool[i].Terminate;
  if FRestPool.Count > 0 then
    FRestSignal.Release(FRestPool.Count);
  for i := 0 to FRestPool.Count - 1 do
    FRestPool[i].WaitFor;
  FRestPool.Clear;
  FRestLock.Enter;
  try
    n := FRestJobs.Count;
    FRestJobs.Clear;
    TInterlocked.Add(FRestPending, -n);
  finally
    FRestLock.Leave;
  end;
end;

procedure TsgcTraderBroker.DoClearQueues;
var
  vInbound: TArray<TInbound>;
  vCommands: TArray<TProc>;
begin
  while FInbound.Drain(vInbound, 4096) > 0 do;
  while FCommands.Drain(vCommands, 4096) > 0 do;
  if FRecvStamps <> nil then
  begin
    FCoalesceLock.Enter;
    try
      FRecvStamps.Clear;
    finally
      FCoalesceLock.Leave;
    end;
  end;
  if FTapLock <> nil then
  begin
    FTapLock.Enter;
    try
      FTapBooks.Clear;
      FTapTickers.Clear;
      FTapTickersQueued := False;
    finally
      FTapLock.Leave;
    end;
  end;
end;

procedure TsgcTraderBroker.Start;
var
  i: Integer;
begin
  if FEngine <> nil then
    Exit;
  DoClearQueues;
  FStopping := False;
  FRestStop.ResetEvent;
  FPublicUp := False;
  FPublicConnects := 0;
  FStale := False;
  TInterlocked.Exchange(FRateBlockedUntil, 0);
  FSession.Start(FHasCredentials);
  TInterlocked.Exchange(FActive, 1);
  PostCommand(DoStartCmd);
  for i := 1 to FRestThreads do
    FRestPool.Add(TRestThread.Create(Self));
  FEngine := TEngineThread.Create(Self);
end;

procedure TsgcTraderBroker.Stop;
begin
  if FEngine = nil then
    Exit;
  TInterlocked.Exchange(FActive, 0);
  FStopping := True;
  FWake.SetEvent;
  FEngine.WaitFor;
  FreeAndNil(FEngine);
  // the engine has ended: its candle cache state is safe to read here
  DoSaveCandleCaches;
  DoStopRest;
  DoClearQueues;
  FSession.Stop;
end;

procedure TsgcTraderBroker.DoPushInbound(const aChannel: string; aRecvMs: Int64;
const aRaw: string; aPrivate, aRecord: Boolean);
var
  vItem: TInbound;
begin
  // first, closest to the socket receive
  vItem.StampMs := sgcTraderMonoMs;
  if not GetActive then
    Exit;
  if aRecord and Assigned(FRecorder) then
  begin
    if aPrivate then
      FRecorder.Add(CS_SGCTRADER_BROKER_PRIVATE_MARK + aChannel, aRecvMs, aRaw)
    else
      FRecorder.Add(aChannel, aRecvMs, aRaw);
  end;
  vItem.Channel := aChannel;
  vItem.RecvMs := aRecvMs;
  vItem.Raw := aRaw;
  vItem.IsPrivate := aPrivate;
  FInbound.Push(vItem, aPrivate);
  FWake.SetEvent;
end;

procedure TsgcTraderBroker.PushInbound(const aChannel: string; aRecvMs: Int64;
const aRaw: string; aPrivate: Boolean);
begin
  DoPushInbound(aChannel, aRecvMs, aRaw, aPrivate, True);
end;

procedure TsgcTraderBroker.PushReplay(const aRecord: TsgcTraderReplayRecord);
begin
  if (aRecord.Channel <> '') and
    (aRecord.Channel[1] = CS_SGCTRADER_BROKER_PRIVATE_MARK) then
    DoPushInbound(System.Copy(aRecord.Channel, 2, MaxInt), aRecord.RecvMs,
      aRecord.Raw, True, False)
  else
    DoPushInbound(aRecord.Channel, aRecord.RecvMs, aRecord.Raw, False, False);
end;

procedure TsgcTraderBroker.DoEngineLoop;
var
  vInbound: TArray<TInbound>;
  vCommands: TArray<TProc>;
  vNextTick, vNow: UInt64;
  vWait, vHeld: Int64;
  i, n, m: Integer;
begin
{$IFDEF MSWINDOWS}
  // a held publish waits a few ms: the default timer resolution would round
  // that wait up to the 15.6 ms system tick
  FPublishTimer := DoCreateWaitableTimerExW(nil, nil,
    CS_CREATE_WAITABLE_TIMER_HIGH_RESOLUTION, CS_TIMER_ALL_ACCESS);
  if FPublishTimer = 0 then
    FPublishTimer := DoCreateWaitableTimerW(nil, False, nil);
{$ENDIF}
  try
    vNextTick := TThread.GetTickCount64 + CS_SGCTRADER_BROKER_TICK_MS;
    while not FStopping do
    begin
      if FInbound.IsEmpty and FCommands.IsEmpty then
      begin
        vWait := Int64(vNextTick) - Int64(TThread.GetTickCount64);
        if FPublishDueMs > 0 then
        begin
          // an event held for its slot (see Publish policy)
          vHeld := FPublishDueMs - sgcTraderMonoMs;
          if vHeld < 1 then
            vHeld := 1;
          if vHeld < vWait then
            vWait := vHeld;
          DoEngineWait(vWait);
        end
        else if vWait > 0 then
          FWake.WaitFor(Cardinal(vWait));
      end;
      repeat
        FHadPublic := False;
        m := FInbound.Drain(vInbound, CS_INBOUND_BATCH);
        for i := 0 to m - 1 do
        begin
          DoProcessInbound(vInbound[i]);
          // private events are never held; while a flood keeps the queue
          // busy the dirty events publish when they are due
          if vInbound[i].IsPrivate then
          begin
            DoPublish(sgcTraderMonoMs);
            FEventsPushed := True;
            DoSignalEvents;
          end
          else if (FPublishDueMs > 0) and (sgcTraderMonoMs >= FPublishDueMs)
          then
          begin
            DoPublish(sgcTraderMonoMs);
            DoSignalEvents;
          end;
        end;
        if FHadPublic then
        begin
          FSession.PublicMessage(0);
          if FMarketTap <> nil then
            FMarketTap.FSession.PublicMessage(0);
        end;
        n := FCommands.Drain(vCommands, CS_COMMAND_BATCH);
        for i := 0 to n - 1 do
        begin
          try
            vCommands[i]();
          except
            on E: Exception do
              DoMessage(bekError, '', E.Message);
          end;
          vCommands[i] := nil;
        end;
        // a command may have pushed events of its own
        if n > 0 then
          FEventsPushed := True;
        // the inbound queue is drained, or the oldest change is due
        if FInbound.IsEmpty or
          ((FPublishDueMs > 0) and (sgcTraderMonoMs >= FPublishDueMs)) then
          DoPublish(sgcTraderMonoMs);
        vNow := TThread.GetTickCount64;
        if vNow >= vNextTick then
        begin
          try
            DoHousekeeping;
          except
            on E: Exception do
              DoMessage(bekError, '', 'Housekeeping: ' + E.Message);
          end;
          FEventsPushed := True;
          DoPublish(sgcTraderMonoMs);
          vNextTick := vNow + CS_SGCTRADER_BROKER_TICK_MS;
        end;
        DoSignalEvents;
      until (m + n = 0) or FStopping;
    end;
  finally
{$IFDEF MSWINDOWS}
    if FPublishTimer <> 0 then
    begin
      DoCloseHandle(FPublishTimer);
      FPublishTimer := 0;
    end;
{$ENDIF}
  end;
end;

procedure TsgcTraderBroker.DoEngineWait(aMs: Int64);
{$IFDEF MSWINDOWS}
var
  vDue: Int64;
  vHandles: array [0 .. 1] of THandle;
{$ENDIF}
begin
  if aMs <= 0 then
    Exit;
{$IFDEF MSWINDOWS}
  if FPublishTimer <> 0 then
  begin
    // relative due time, in 100 ns units
    vDue := -aMs * 10000;
    if DoSetWaitableTimer(FPublishTimer, vDue, 0, nil, nil, False) then
    begin
      vHandles[0] := FWake.Handle;
      vHandles[1] := FPublishTimer;
      DoWaitForMultipleObjects(2, @vHandles[0], False, Cardinal(aMs) + 100);
      DoCancelWaitableTimer(FPublishTimer);
      Exit;
    end;
  end;
{$ENDIF}
  FWake.WaitFor(Cardinal(aMs));
end;

procedure TsgcTraderBroker.DoProcessInbound(const aItem: TInbound);
begin
  if not aItem.IsPrivate then
    FHadPublic := True;
  FCurStampMs := aItem.StampMs;
  try
    try
      // one failure, one notice: the twin of the conn error item just
      // reported never reaches the adapter
      if not DoConnErrorTwin(aItem.Channel, aItem.Raw) then
        DoHandleMessage(aItem.Channel, aItem.Raw, aItem.RecvMs);
    except
      on E: Exception do
        DoMessage(bekError, '', aItem.Channel + ': ' + E.Message);
    end;
  finally
    FCurStampMs := 0;
  end;
end;

function TsgcTraderBroker.DoConnErrorTwin(const aChannel, aRaw: string)
  : Boolean;
var
  vLast: TConnError;
  vText: string;
  vNow: Int64;
begin
  // FConnErrors is only touched here, on the engine worker: no lock. The
  // sink of a connection pushes the items of its OnException and OnError in
  // the order the library fires them, and the inbound queue keeps that
  // order, so the twin arrives after the item it repeats
  Result := False;
  if System.Copy(aRaw, 1, Length(CS_CONN_ERROR)) <> CS_CONN_ERROR then
    Exit;
  vText := System.Copy(aRaw, Length(CS_CONN_ERROR) + 1, MaxInt);
  vNow := FClock.LocalNow;
  // the twin tells the same failure in other words, one text holds the
  // other (OnError: 'Error writing message <text of the exception>.'); the
  // same text twice is two failures and both are reported
  if FConnErrors.TryGetValue(aChannel, vLast) and
    (vNow - vLast.Ms <= CS_CONN_ERROR_TWIN_MS) and (vText <> vLast.Text) and
    ((Pos(vLast.Text, vText) > 0) or (Pos(vText, vLast.Text) > 0)) then
  begin
    // a failure pairs once, the next item starts a new one
    FConnErrors.Remove(aChannel);
    sgcTraderLog.Info('Broker', aChannel + ', the same failure again: '
      + vText);
    Exit(True);
  end;
  vLast.Text := vText;
  vLast.Ms := vNow;
  FConnErrors.AddOrSetValue(aChannel, vLast);
end;

procedure TsgcTraderBroker.DoHousekeeping;
var
  vNow, vUntil, vAfter: Int64;
  vTimedOut: TArray<TsgcTraderOrder>;
  vStale: Boolean;
  i: Integer;
begin
  DoCandleCacheTick;
  vNow := FClock.LocalNow;
  if (FHeldDueMs > 0) and (vNow >= FHeldDueMs) then
    DoSendHeld;
  vTimedOut := FOrders.CheckTimeouts(vNow, FOrderTimeoutMs);
  for i := 0 to High(vTimedOut) do
  begin
    try
      DoQueryOrder(vTimedOut[i]);
    except
      on E: Exception do
        DoMessage(bekError, vTimedOut[i].Symbol,
          'Query order ' + vTimedOut[i].ClientOrderId + ': ' + E.Message);
    end;
  end;
  if (FReconcileQueries.Count > 0) and
    (vNow - FReconcileQuerySince > FOrderTimeoutMs) then
    DoReconcileQueryDone('', 'no answer to the order queries within ' +
      IntToStr(FOrderTimeoutMs) + ' ms');
  if FPublicUp and DoHasLiveSubs then
  begin
    vAfter := DoPublicSilentAfterMs;
    vStale := FSession.IsStale(vAfter);
    if vStale and not FStale and DoDropPublic then
    begin
      // ... the adapter reconnects: trading stays off until it is back
      DoMessage(bekInfo, '', 'No public data for more than ' + IntToStr(vAfter)
        + ' ms, reconnecting');
      DoPublicStaleCmd;
    end
    else if vStale <> FStale then
    begin
      FStale := vStale;
      if vStale then
        DoSessionEvent('Market data stale')
      else
        DoSessionEvent('Market data live');
    end;
  end;
  vUntil := TInterlocked.Read(FRateBlockedUntil);
  if (vUntil > 0) and (vNow >= vUntil) then
    if TInterlocked.CompareExchange(FRateBlockedUntil, 0, vUntil) = vUntil then
      DoSessionEvent('Rate limit block ended');
  DoTick;
end;

function TsgcTraderBroker.DoCoalesceKey(aKind: TsgcTraderBrokerEventKind;
const aSymbol: string; aInterval: TsgcTraderInterval): string;
begin
  Result := IntToStr(Ord(aKind)) + '|' + IntToStr(Ord(aInterval)) + '|'
    + aSymbol;
end;

procedure TsgcTraderBroker.DoMarkDirty(aKind: TsgcTraderBrokerEventKind;
const aSymbol: string; aInterval: TsgcTraderInterval; aVersion: Int64);
var
  vEvent, vOld: TsgcTraderBrokerEvent;
  vKey: string;
  vDue: Int64;
begin
  vEvent := Default (TsgcTraderBrokerEvent);
  vEvent.Kind := aKind;
  vEvent.Symbol := aSymbol;
  vEvent.Interval := aInterval;
  vEvent.Version := aVersion;
  vEvent.RecvStampMs := FCurStampMs;
  vKey := DoCoalesceKey(aKind, aSymbol, aInterval);
  // several changes in one batch: the newest stamp wins
  if FDirty.TryGetValue(vKey, vOld) and (vOld.RecvStampMs > vEvent.RecvStampMs)
  then
    vEvent.RecvStampMs := vOld.RecvStampMs;
  FDirty.AddOrSetValue(vKey, vEvent);
  // published when the round drains the inbound queue, at the latest
  // CS_SGCTRADER_BROKER_PUBLISH_MAX_MS from now (see Publish policy)
  vDue := sgcTraderMonoMs + CS_SGCTRADER_BROKER_PUBLISH_MAX_MS;
  if (FPublishDueMs = 0) or (vDue < FPublishDueMs) then
    FPublishDueMs := vDue;
end;

procedure TsgcTraderBroker.DoPublish(aNow: Int64);
var
  vPair: TPair<string, TsgcTraderBrokerEvent>;
  vEvent: TsgcTraderBrokerEvent;
  vPush: Boolean;
  vStamp, vSlot, vAt, vDue: Int64;
  vTicker: TsgcTraderTicker;
  vTickers: TArray<TsgcTraderTicker>;
  vStamps: TArray<Int64>;
begin
  FPublishDueMs := 0;
  if FDirty.Count = 0 then
    Exit;
  vDue := 0;
  for vPair in FDirty do
  begin
    vEvent := vPair.Value;
    // rate cap per market data key (GCRA, see Publish policy)
    if (vEvent.Kind in CS_PUBLISH_CAPPED) and (FMarketTap = nil) then
    begin
      if not FPubSlots.TryGetValue(vPair.Key, vSlot) then
        vSlot := 0;
      vAt := vSlot - (CS_SGCTRADER_BROKER_PUBLISH_BURST - 1) *
        CS_SGCTRADER_BROKER_PUBLISH_KEY_MS;
      if aNow < vAt then
      begin
        FHeld.Add(vPair);
        if (vDue = 0) or (vAt < vDue) then
          vDue := vAt;
        Continue;
      end;
      if vSlot < aNow then
        vSlot := aNow;
      FPubSlots.AddOrSetValue(vPair.Key,
        vSlot + CS_SGCTRADER_BROKER_PUBLISH_KEY_MS);
    end;
    // the engine is the only writer of the stores, so it reads them unlocked
    if (vEvent.Kind = bekTicker) and (FMarketTap <> nil) and
      FTickers.TryGetValue(vEvent.Symbol, vTicker) then
    begin
      SetLength(vTickers, Length(vTickers) + 1);
      vTickers[High(vTickers)] := vTicker;
      SetLength(vStamps, Length(vStamps) + 1);
      vStamps[High(vStamps)] := vEvent.RecvStampMs;
    end;
    if (vEvent.Kind = bekBookChanged) and (FMarketTap <> nil) then
      DoTapBook(vEvent.Symbol, vEvent.RecvStampMs);
    FCoalesceLock.Enter;
    try
      vPush := not FCoalesced.ContainsKey(vPair.Key);
      if vPush then
        FCoalesced.Add(vPair.Key, True);
      // an event still pending keeps its place in the queue, the stamp
      // moves on to the newest
      if (vEvent.RecvStampMs > 0) and
        ((not FRecvStamps.TryGetValue(vPair.Key, vStamp)) or
        (vStamp < vEvent.RecvStampMs)) then
        FRecvStamps.AddOrSetValue(vPair.Key, vEvent.RecvStampMs);
    finally
      FCoalesceLock.Leave;
    end;
    // bounded by the number of keys, so it is safe to push it as critical
    if vPush then
    begin
      FEvents.Push(vEvent, True);
      FEventsPushed := True;
    end;
  end;
  if Length(vTickers) > 0 then
    DoTapTickers(vTickers, vStamps);
  FDirty.Clear;
  // the held events wait for their slot, with their newest stamp
  for vPair in FHeld do
    FDirty.Add(vPair.Key, vPair.Value);
  FHeld.Clear;
  FPublishDueMs := vDue;
end;

procedure TsgcTraderBroker.DoSignalEvents;
begin
  if not FEventsPushed then
    Exit;
  FEventsPushed := False;
  if Assigned(FOnEventsReady) then
  begin
    try
      FOnEventsReady();
    except
      on E: Exception do
        DoMessage(bekError, '', 'OnEventsReady: ' + E.Message);
    end;
  end;
end;

function TsgcTraderBroker.DrainEvents(var aEvents
  : TArray<TsgcTraderBrokerEvent>; aMax: Integer): Integer;
var
  i: Integer;
  vLocked: Boolean;
begin
  Result := FEvents.Drain(aEvents, aMax);
  vLocked := False;
  try
    for i := 0 to Result - 1 do
      if aEvents[i].Kind in CS_COALESCED then
      begin
        if not vLocked then
        begin
          FCoalesceLock.Enter;
          vLocked := True;
        end;
        FCoalesced.Remove(DoCoalesceKey(aEvents[i].Kind, aEvents[i].Symbol,
          aEvents[i].Interval));
      end;
  finally
    if vLocked then
      FCoalesceLock.Leave;
  end;
end;

function TsgcTraderBroker.TakeRecvStamp(aKind: TsgcTraderBrokerEventKind;
const aSymbol: string; aInterval: TsgcTraderInterval): Int64;
var
  vKey: string;
begin
  if aKind <> bekCandles then
    aInterval := CS_NO_INTERVAL;
  vKey := DoCoalesceKey(aKind, aSymbol, aInterval);
  FCoalesceLock.Enter;
  try
    if not FRecvStamps.TryGetValue(vKey, Result) then
      Result := 0
    else if Result <> 0 then
      FRecvStamps[vKey] := 0;
  finally
    FCoalesceLock.Leave;
  end;
end;

procedure TsgcTraderBroker.DoMessage(aKind: TsgcTraderBrokerEventKind;
const aSymbol, aText: string);
var
  vEvent: TsgcTraderBrokerEvent;
begin
  vEvent := Default (TsgcTraderBrokerEvent);
  vEvent.Kind := aKind;
  vEvent.Symbol := aSymbol;
  vEvent.Text := aText;
  FEvents.Push(vEvent, False);
end;

procedure TsgcTraderBroker.DoPostError(const aText: string);
var
  vText: string;
begin
  vText := aText;
  PostCommand(procedure
    begin
      DoMessage(bekError, '', vText);
    end);
end;

procedure TsgcTraderBroker.DoSessionEvent(const aReason: string);
var
  vEvent: TsgcTraderBrokerEvent;
begin
  vEvent := Default (TsgcTraderBrokerEvent);
  vEvent.Kind := bekSessionState;
  vEvent.SessionState := FSession.State;
  vEvent.Text := aReason;
  FEvents.Push(vEvent, True);
end;

procedure TsgcTraderBroker.DoRiskEvent(aKind: TsgcTraderBrokerEventKind;
const aOrder: TsgcTraderOrder; const aReason: string);
var
  vEvent: TsgcTraderBrokerEvent;
begin
  vEvent := Default (TsgcTraderBrokerEvent);
  vEvent.Kind := aKind;
  vEvent.Symbol := aOrder.Symbol;
  vEvent.Order := aOrder;
  vEvent.Text := aReason;
  FEvents.Push(vEvent, True);
end;

procedure TsgcTraderBroker.DoSessionChanged(Sender: TObject;
aOld, aNew: TsgcTraderSessionState; const aReason: string);
var
  vEvent: TsgcTraderBrokerEvent;
begin
  vEvent := Default (TsgcTraderBrokerEvent);
  vEvent.Kind := bekSessionState;
  vEvent.SessionState := aNew;
  vEvent.Text := aReason;
  FEvents.Push(vEvent, True);
end;

procedure TsgcTraderBroker.DoOrderChanged(Sender: TObject;
const aOrder: TsgcTraderOrder);
var
  vEvent: TsgcTraderBrokerEvent;
  vId: string;
  vNew: TsgcTraderOrder;
begin
  vEvent := Default (TsgcTraderBrokerEvent);
  vEvent.Kind := bekOrderChanged;
  vEvent.Symbol := aOrder.Symbol;
  vEvent.Version := FOrders.Version;
  vEvent.Order := aOrder;
  FEvents.Push(vEvent, True);
  vId := aOrder.ClientOrderId;
  if FCancelOnAck.ContainsKey(vId) then
  begin
    if aOrder.Status in [tosNew, tosPartiallyFilled] then
    begin
      FCancelOnAck.Remove(vId);
      PostCommand(procedure
        begin
          DoCancelCmd(vId, True);
        end);
    end
    else if sgcTraderIsFinal(aOrder.Status) then
      FCancelOnAck.Remove(vId);
  end;
  if FPendingReplace.TryGetValue(vId, vNew) then
  begin
    if aOrder.Status = tosCanceled then
    begin
      FPendingReplace.Remove(vId);
      vNew.Qty := vNew.Qty - aOrder.FilledQty;
      if vNew.Qty > TsgcTraderDecimal.Zero then
        PostCommand(procedure
          begin
            DoPlaceCmd(vNew, True);
          end)
      else
        DoMessage(bekInfo, aOrder.Symbol, 'Amend of ' + vId +
          ': nothing left to place');
    end
    else if sgcTraderIsFinal(aOrder.Status) or
      (aOrder.Status in [tosNew, tosPartiallyFilled]) then
    begin
      FPendingReplace.Remove(vId);
      DoMessage(bekInfo, aOrder.Symbol, 'Amend of ' + vId + ' dropped: order ' +
        sgcTraderEnumToStr(aOrder.Status));
    end;
  end;
end;

procedure TsgcTraderBroker.DoBookNeedResync(Sender: TObject;
const aReason: string);
var
  vSymbol: string;
  vBook: TsgcTraderOrderBook;
begin
  if not FBookSymbols.TryGetValue(Sender, vSymbol) then
    Exit;
  vBook := TsgcTraderOrderBook(Sender);
  // Binance: the deltas that arrive while the REST snapshot is in flight are
  // buffered and replayed on it. An out of sync book would drop them, and the
  // first delta after the snapshot would then fail the sequence rule again.
  // Bybit and OKX wait for the snapshot pushed on the stream, which an out of
  // sync book takes as well; a bspNone book keeps waiting for a snapshot.
  if vBook.Policy in [bspBinanceSpot, bspBinanceFutures] then
    vBook.ResetForResync;
  DoMarkDirty(bekBookChanged, vSymbol, CS_NO_INTERVAL, vBook.Version);
  DoMessage(bekInfo, vSymbol, 'Book resync: ' + aReason);
  PostCommand(procedure
    begin
      DoResyncBook(vSymbol);
    end);
end;

function TsgcTraderBroker.DoFindBook(const aSymbol: string)
  : TsgcTraderOrderBook;
begin
  // engine worker: the only writer of FBooks, reads need no lock
  if not FBooks.TryGetValue(aSymbol, Result) then
    Result := nil;
end;

procedure TsgcTraderBroker.DoEnsureBook(const aSymbol: string);
var
  vBook: TsgcTraderOrderBook;
begin
  if DoFindBook(aSymbol) <> nil then
    Exit;
  vBook := TsgcTraderOrderBook.Create(DoSequencePolicy(aSymbol), FTimeSource);
  vBook.OnNeedResync := DoBookNeedResync;
  FStoreLock.Enter;
  try
    FBooks.Add(aSymbol, vBook);
  finally
    FStoreLock.Leave;
  end;
  FBookSymbols.Add(vBook, aSymbol);
end;

function TsgcTraderBroker.DoGetSeries(const aSymbol: string;
aInterval: TsgcTraderInterval; aCreate: Boolean): TsgcTraderCandleSeries;
var
  vKey: string;
begin
  vKey := aSymbol + '|' + sgcTraderIntervalToStr(aInterval);
  FStoreLock.Enter;
  try
    if not FSeries.TryGetValue(vKey, Result) then
    begin
      Result := nil;
      if aCreate then
      begin
        Result := TsgcTraderCandleSeries.Create(FBrokerId, aSymbol, aInterval);
        FSeries.Add(vKey, Result);
      end;
    end;
  finally
    FStoreLock.Leave;
  end;
end;

function TsgcTraderBroker.DoSubKey(const aSymbol: string;
aStream: TsgcTraderStream; aInterval: TsgcTraderInterval): string;
begin
  Result := aSymbol + '|' + IntToStr(Ord(aStream));
  if aStream = stCandles then
    Result := Result + '|' + IntToStr(Ord(aInterval));
end;

{ commands }

procedure TsgcTraderBroker.Subscribe(const aSymbol: string;
aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vSymbol: string;
begin
  vSymbol := aSymbol;
  PostCommand(procedure
    begin
      DoSubscribeCmd(vSymbol, aStreams, aInterval);
    end);
end;

procedure TsgcTraderBroker.Unsubscribe(const aSymbol: string;
aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vSymbol: string;
begin
  vSymbol := aSymbol;
  PostCommand(procedure
    begin
      DoUnsubscribeCmd(vSymbol, aStreams, aInterval);
    end);
end;

procedure TsgcTraderBroker.RequestCandles(const aSymbol: string;
aInterval: TsgcTraderInterval; aEndTime: Int64; aCount: Integer);
var
  vSymbol: string;
begin
  vSymbol := aSymbol;
  PostCommand(procedure
    begin
      DoRequestCandlesCmd(vSymbol, aInterval, aEndTime, aCount);
    end);
end;

function TsgcTraderBroker.PlaceOrder(const aOrder: TsgcTraderOrder;
aConfirmed: Boolean): string;
var
  vOrder: TsgcTraderOrder;
begin
  vOrder := aOrder;
  if vOrder.ClientOrderId = '' then
    vOrder.ClientOrderId := FOrders.NewClientOrderId(FMaxClientOrderIdLen);
  Result := vOrder.ClientOrderId;
  PostCommand(procedure
    begin
      DoPlaceCmd(vOrder, aConfirmed);
    end);
end;

function TsgcTraderBroker.AmendOrder(const aClientOrderId: string;
const aNewPrice, aNewQty: TsgcTraderDecimal): string;
var
  vId, vNewId: string;
  vPrice, vQty: TsgcTraderDecimal;
  vOrder: TsgcTraderOrder;
begin
  vId := aClientOrderId;
  vPrice := aNewPrice;
  vQty := aNewQty;
  // ... an unknown order (DoAmendCmd reports it) is checked as an empty one
  FOrders.TryGetByClientId(vId, vOrder);
  if DoCanAmend(vOrder) then
    vNewId := vId
  else
    vNewId := FOrders.NewClientOrderId(FMaxClientOrderIdLen);
  Result := vNewId;
  PostCommand(procedure
    begin
      DoAmendCmd(vId, vNewId, vPrice, vQty);
    end);
end;

procedure TsgcTraderBroker.CancelOrder(const aClientOrderId: string);
var
  vId: string;
begin
  vId := aClientOrderId;
  PostCommand(procedure
    begin
      DoCancelCmd(vId, False);
    end);
end;

procedure TsgcTraderBroker.CancelAll(const aSymbol: string);
var
  vSymbol: string;
begin
  vSymbol := aSymbol;
  PostCommand(procedure
    begin
      DoCancelAllCmd(vSymbol);
    end);
end;

procedure TsgcTraderBroker.SetLeverage(const aSymbol: string;
aLeverage: Integer);
var
  vSymbol: string;
begin
  vSymbol := aSymbol;
  PostCommand(procedure
    begin
      DoSetLeverageCmd(vSymbol, aLeverage);
    end);
end;

procedure TsgcTraderBroker.SetMarginMode(const aSymbol: string;
aMode: TsgcTraderMarginMode);
var
  vSymbol: string;
begin
  vSymbol := aSymbol;
  PostCommand(procedure
    begin
      DoSetMarginModeCmd(vSymbol, aMode);
    end);
end;

procedure TsgcTraderBroker.KillSwitch;
begin
  FRisk.LockTrading;
  // after the lock: DoReconcileDone checks the lock again after a reset
  FKillSwitchActive := True;
  PostCommand(procedure
    begin
      DoMessage(bekInfo, '', 'Kill switch: trading locked');
    end);
  CancelAll('');
end;

{ engine worker commands }

procedure TsgcTraderBroker.DoStartCmd;
begin
  try
    DoLoadInstruments;
  except
    on E: Exception do
      DoMessage(bekError, '', 'Load instruments: ' + E.Message);
  end;
  if FOffline then
    Exit;
  try
    DoConnectPublic;
  except
    on E: Exception do
      DoMessage(bekError, '', 'Connect public: ' + E.Message);
  end;
  if FHasCredentials then
  begin
    try
      DoConnectPrivate;
    except
      on E: Exception do
        DoMessage(bekError, '', 'Connect private: ' + E.Message);
    end;
  end;
end;

procedure TsgcTraderBroker.DoSubscribeCmd(const aSymbol: string;
aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vStream: TsgcTraderStream;
  vNew: TsgcTraderStreams;
  vKey: string;
  vSub: TSubscription;
begin
  vNew := [];
  for vStream := Low(TsgcTraderStream) to High(TsgcTraderStream) do
  begin
    if not(vStream in aStreams) then
      Continue;
    vKey := DoSubKey(aSymbol, vStream, aInterval);
    if FSubs.TryGetValue(vKey, vSub) then
      Inc(vSub.Count)
    else
    begin
      vSub.Symbol := aSymbol;
      vSub.Stream := vStream;
      vSub.Interval := aInterval;
      vSub.Count := 1;
      Include(vNew, vStream);
    end;
    FSubs.AddOrSetValue(vKey, vSub);
  end;
  if vNew = [] then
    Exit;
  if stBook in vNew then
    DoEnsureBook(aSymbol);
  if stCandles in vNew then
    DoLoadCandleCache(aSymbol, aInterval);
  try
    DoSubscribe(aSymbol, vNew, aInterval);
  except
    on E: Exception do
    begin
      // before the first instruments the subscription is marked failed and
      // sent again by ApplyInstruments, which reports a failure of that
      // resend: no notice now
      if not FInstrumentsApplied then
      begin
        for vStream := Low(TsgcTraderStream) to High(TsgcTraderStream) do
        begin
          vKey := DoSubKey(aSymbol, vStream, aInterval);
          if (vStream in vNew) and FSubs.TryGetValue(vKey, vSub) then
          begin
            vSub.Failed := True;
            FSubs.AddOrSetValue(vKey, vSub);
          end;
        end;
      end
      else
      begin
        // the venue refused it: reported once, kept for the count of its
        // subscribers, never sent again
        for vStream := Low(TsgcTraderStream) to High(TsgcTraderStream) do
        begin
          vKey := DoSubKey(aSymbol, vStream, aInterval);
          if (vStream in vNew) and FSubs.TryGetValue(vKey, vSub) then
          begin
            vSub.Refused := True;
            FSubs.AddOrSetValue(vKey, vSub);
          end;
        end;
        DoMessage(bekError, aSymbol, 'Subscribe: ' + E.Message);
      end;
    end;
  end;
end;

procedure TsgcTraderBroker.DoUnsubscribeCmd(const aSymbol: string;
aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vStream: TsgcTraderStream;
  vGone: TsgcTraderStreams;
  vKey: string;
  vSub: TSubscription;
begin
  vGone := [];
  for vStream := Low(TsgcTraderStream) to High(TsgcTraderStream) do
  begin
    if not(vStream in aStreams) then
      Continue;
    vKey := DoSubKey(aSymbol, vStream, aInterval);
    if not FSubs.TryGetValue(vKey, vSub) then
      Continue;
    Dec(vSub.Count);
    if vSub.Count <= 0 then
    begin
      FSubs.Remove(vKey);
      // the venue never took a refused or a held one
      if not vSub.Refused and not vSub.Failed then
        Include(vGone, vStream);
    end
    else
      FSubs.AddOrSetValue(vKey, vSub);
  end;
  if vGone = [] then
    Exit;
  if stCandles in vGone then
    DoSaveCandleCache(DoGetSeries(aSymbol, aInterval, False));
  try
    DoUnsubscribe(aSymbol, vGone, aInterval);
  except
    on E: Exception do
      DoMessage(bekError, aSymbol, 'Unsubscribe: ' + E.Message);
  end;
end;

procedure TsgcTraderBroker.DoResubscribeAll;
var
  vKey: string;
  vSub: TSubscription;
begin
  for vKey in FSubs.Keys.ToArray do
  begin
    // a held one after the first instruments waits for its grace
    if not FSubs.TryGetValue(vKey, vSub) or vSub.Refused or
      (vSub.Failed and FInstrumentsApplied) then
      Continue;
    try
      DoSubscribe(vSub.Symbol, [vSub.Stream], vSub.Interval);
    except
      on E: Exception do
        // a reconnect before the first instruments: the adapter knows no
        // symbol yet, ApplyInstruments sends it again (see DoSubscribeCmd)
        if not FInstrumentsApplied then
        begin
          vSub.Failed := True;
          FSubs.AddOrSetValue(vKey, vSub);
        end
        else
        begin
          vSub.Refused := True;
          FSubs.AddOrSetValue(vKey, vSub);
          DoMessage(bekError, vSub.Symbol, 'Subscribe: ' + E.Message);
        end;
    end;
  end;
end;

procedure TsgcTraderBroker.DoSendHeldSub(const aKey: string;
aSub: TSubscription);
begin
  aSub.Failed := False;
  FSubs.AddOrSetValue(aKey, aSub);
  try
    DoSubscribe(aSub.Symbol, [aSub.Stream], aSub.Interval);
  except
    on E: Exception do
    begin
      // the venue refused it: reported once, never sent again
      aSub.Refused := True;
      FSubs.AddOrSetValue(aKey, aSub);
      DoMessage(bekError, aSub.Symbol, 'Subscribe: ' + E.Message);
    end;
  end;
end;

procedure TsgcTraderBroker.DoSendHeld;
var
  vKey: string;
  vSub: TSubscription;
  vHeld: TArray<TPendingCandles>;
  i: Integer;
  vWanted: Boolean;
begin
  // the grace of the subscriptions the first instruments did not list is
  // over: the ones still wanted are sent, or refused once
  FHeldDueMs := 0;
  for vKey in FSubs.Keys.ToArray do
    if FSubs.TryGetValue(vKey, vSub) and vSub.Failed then
      DoSendHeldSub(vKey, vSub);
  // their candle requests, for a symbol the screen still subscribes (any
  // stream, refused or not: sent as before the grace); the defaults it
  // left have no subscription and are dropped
  vHeld := FHeldCandles;
  FHeldCandles := nil;
  for i := 0 to High(vHeld) do
  begin
    vWanted := False;
    for vSub in FSubs.Values do
      if vSub.Symbol = vHeld[i].Symbol then
      begin
        vWanted := True;
        Break;
      end;
    if vWanted then
      DoRequestCandlesCmd(vHeld[i].Symbol, vHeld[i].Interval, vHeld[i].EndTime,
        vHeld[i].Count);
  end;
end;

function TsgcTraderBroker.DoHasLiveSubs: Boolean;
var
  vSub: TSubscription;
begin
  // a refused subscription streams nothing: watching it for silence would
  // drop and reconnect a connection with nothing to deliver, again and again
  for vSub in FSubs.Values do
    if not vSub.Refused then
      Exit(True);
  Result := False;
end;

procedure TsgcTraderBroker.DoRequestCandlesCmd(const aSymbol: string;
aInterval: TsgcTraderInterval; aEndTime: Int64; aCount: Integer);
var
  vInstrument: TsgcTraderInstrument;
  vPending: TPendingCandles;
  vCount: Integer;
begin
  DoLoadCandleCache(aSymbol, aInterval);
  // before the first instruments the adapter knows no symbol: the request
  // is kept and sent by ApplyInstruments
  if not FInstrumentsApplied and not FInstruments.TryGet(FBrokerId, aSymbol,
    vInstrument) then
  begin
    vPending.Symbol := aSymbol;
    vPending.Interval := aInterval;
    vPending.EndTime := aEndTime;
    vPending.Count := aCount;
    FPendingCandles := FPendingCandles + [vPending];
    Exit;
  end;
  // a series loaded from the cache only needs the bars since its newest
  vCount := DoCandleBackfillCount(aSymbol, aInterval, aEndTime, aCount);
  try
    DoRequestCandles(aSymbol, aInterval, aEndTime, vCount);
  except
    on E: Exception do
      DoMessage(bekError, aSymbol, 'Request candles: ' + E.Message);
  end;
end;

procedure TsgcTraderBroker.DoLoadCandleCache(const aSymbol: string;
aInterval: TsgcTraderInterval);
var
  vSeries: TsgcTraderCandleSeries;
  vKey: string;
begin
  vSeries := DoGetSeries(aSymbol, aInterval, True);
  if FCandleCache = nil then
    Exit;
  vKey := aSymbol + '|' + sgcTraderIntervalToStr(aInterval);
  // once per series: later subscribes find the series in memory
  if FCandleSaved.ContainsKey(vKey) then
    Exit;
  FCandleSaved.Add(vKey, -1);
  if (vSeries.Count > 0) or not FCandleCache.Load(vSeries) or (vSeries.Count = 0)
  then
    Exit;
  // older than the backfill window: the merge would leave a hole, so the
  // series starts empty and the first page is a full reload
  if sgcTraderCandleGapCount(vSeries.NewestOpenTime, FTimeSource(), aInterval,
    CsgcTraderCandleCacheGapBars) = 0 then
  begin
    sgcTraderLog.Info('Candles', 'cache %s %s %s is older than %d bars: ' +
      'full reload', [FBrokerId, aSymbol, sgcTraderIntervalToStr(aInterval),
      CsgcTraderCandleCacheGapBars]);
    vSeries.Clear;
    Exit;
  end;
  FCandleCached.AddOrSetValue(vKey, True);
  FCandleSaved[vKey] := vSeries.Version;
  sgcTraderLog.Info('Candles', 'cache %s %s %s: %d bars loaded',
    [FBrokerId, aSymbol, sgcTraderIntervalToStr(aInterval), vSeries.Count]);
  // published at once: the chart shows the cached bars before any REST
  DoMarkDirty(bekCandles, aSymbol, aInterval, vSeries.Version);
end;

function TsgcTraderBroker.DoCandleBackfillCount(const aSymbol: string;
aInterval: TsgcTraderInterval; aEndTime: Int64; aCount: Integer): Integer;
var
  vKey: string;
  vSeries: TsgcTraderCandleSeries;
begin
  Result := aCount;
  vKey := aSymbol + '|' + sgcTraderIntervalToStr(aInterval);
  // only the newest page (aEndTime 0) of a series loaded from the cache
  if (aEndTime > 0) or (aCount <= 0) or not FCandleCached.ContainsKey(vKey) then
    Exit;
  vSeries := DoGetSeries(aSymbol, aInterval, False);
  if (vSeries = nil) or (vSeries.Count = 0) then
    Exit;
  Result := sgcTraderCandleGapCount(vSeries.NewestOpenTime, FTimeSource(),
    aInterval, aCount);
  if Result = 0 then
  begin
    // the gap is longer than the page: a full reload, never a hole
    FCandleCached.Remove(vKey);
    vSeries.Clear;
    DoMarkDirty(bekCandles, aSymbol, aInterval, vSeries.Version);
    sgcTraderLog.Info('Candles', 'cache %s %s %s is older than %d bars: ' +
      'full reload', [FBrokerId, aSymbol,
      sgcTraderIntervalToStr(aInterval), aCount]);
    Result := aCount;
  end;
end;

procedure TsgcTraderBroker.DoSaveCandleCache(aSeries: TsgcTraderCandleSeries);
var
  vKey: string;
  vSaved: Int64;
begin
  if (FCandleCache = nil) or (aSeries = nil) then
    Exit;
  vKey := aSeries.Symbol + '|' + sgcTraderIntervalToStr(aSeries.Interval);
  // the series this run loaded or subscribed, and only when it changed
  if not FCandleSaved.TryGetValue(vKey, vSaved) or (aSeries.Count = 0) or
    (aSeries.Version = vSaved) then
    Exit;
  FCandleSaved[vKey] := aSeries.Version;
  FCandleCache.SaveAsync(aSeries);
end;

procedure TsgcTraderBroker.DoSaveCandleCaches;
var
  vList: TArray<TsgcTraderCandleSeries>;
  i: Integer;
begin
  if FCandleCache = nil then
    Exit;
  FStoreLock.Enter;
  try
    vList := FSeries.Values.ToArray;
  finally
    FStoreLock.Leave;
  end;
  for i := 0 to High(vList) do
    DoSaveCandleCache(vList[i]);
end;

procedure TsgcTraderBroker.DoCandleCacheTick;
var
  vNow: UInt64;
begin
  if FCandleCache = nil then
    Exit;
  vNow := TThread.GetTickCount64;
  if FCandleSaveAt = 0 then
    FCandleSaveAt := vNow + CS_SGCTRADER_BROKER_CANDLE_SAVE_MS
  else if vNow >= FCandleSaveAt then
  begin
    FCandleSaveAt := vNow + CS_SGCTRADER_BROKER_CANDLE_SAVE_MS;
    DoSaveCandleCaches;
  end;
end;

function TsgcTraderBroker.DoReferencePrice(const aSymbol: string;
const aInstrument: TsgcTraderInstrument): TsgcTraderDecimal;
var
  vBook: TsgcTraderOrderBook;
  vBid, vAsk: TsgcTraderBookLevel;
  vFunding: TsgcTraderFunding;
  vTicker: TsgcTraderTicker;
  vValue: Double;
begin
  Result := TsgcTraderDecimal.Zero;
  vValue := 0;
  FStoreLock.Enter;
  try
    if (aInstrument.Kind = tmkLinearPerp) and FFundings.TryGetValue(aSymbol,
      vFunding) then
      vValue := vFunding.MarkPrice;
    if (vValue <= 0) and FTickers.TryGetValue(aSymbol, vTicker) then
      vValue := vTicker.Last;
  finally
    FStoreLock.Leave;
  end;
  vBook := DoFindBook(aSymbol);
  if ((vValue <= 0) or (aInstrument.Kind = tmkSpot)) and (vBook <> nil) and
    vBook.BestBid(vBid) and vBook.BestAsk(vAsk) and
    (aInstrument.PriceTick.Sign > 0) then
    Exit(TsgcTraderDecimal.FromTicks((vBid.PriceTicks + vAsk.PriceTicks) div 2,
      aInstrument.PriceTick));
  if vValue > 0 then
    TsgcTraderDecimal.TryParse(FloatToStrF(vValue, ffFixed, 18, 8,
      TFormatSettings.Invariant), Result);
end;

function TsgcTraderBroker.DoRiskCheck(const aOrder: TsgcTraderOrder;
aConfirmed: Boolean): Boolean;
var
  vInstrument: TsgcTraderInstrument;
  vCtx: TsgcTraderRiskContext;
  vPosition: TsgcTraderPosition;
  vResult: TsgcTraderRiskResult;
begin
  Result := False;
  if not FSession.TradingAllowed then
  begin
    DoRiskEvent(bekRiskBlocked, aOrder, 'Trading not allowed: ' +
      FSession.BlockReason);
    Exit;
  end;
  if not FInstruments.TryGet(FBrokerId, aOrder.Symbol, vInstrument) then
  begin
    DoRiskEvent(bekRiskBlocked, aOrder, 'Unknown instrument ' + aOrder.Symbol);
    Exit;
  end;
  vCtx := Default (TsgcTraderRiskContext);
  vCtx.Instrument := vInstrument;
  vCtx.ReferencePrice := DoReferencePrice(aOrder.Symbol, vInstrument);
  vCtx.PositionQty := TsgcTraderDecimal.Zero;
  FStoreLock.Enter;
  try
    if FPositions.TryGetValue(aOrder.Symbol, vPosition) then
      vCtx.PositionQty := vPosition.Qty;
  finally
    FStoreLock.Leave;
  end;
  vCtx.IsConfirmed := aConfirmed;
  vResult := FRisk.Check(aOrder, vCtx);
  case vResult.Code of
    rcBlock:
      DoRiskEvent(bekRiskBlocked, aOrder, vResult.Reason);
    rcConfirm:
      DoRiskEvent(bekRiskConfirm, aOrder, vResult.Reason);
  else
    Result := True;
  end;
end;

procedure TsgcTraderBroker.DoPlaceCmd(const aOrder: TsgcTraderOrder;
aConfirmed: Boolean);
var
  vOrder: TsgcTraderOrder;
begin
  if not DoRiskCheck(aOrder, aConfirmed) then
    Exit;
  if not FOrders.Submit(aOrder) then
  begin
    DoRiskEvent(bekRiskBlocked, aOrder, 'Duplicate client order id ' +
      aOrder.ClientOrderId);
    Exit;
  end;
  if not FOrders.TryGetByClientId(aOrder.ClientOrderId, vOrder) then
    vOrder := aOrder;
  try
    DoSendOrder(vOrder);
  except
    on E: Exception do
      FOrders.OnReject(vOrder.ClientOrderId, E.Message);
  end;
end;

function TsgcTraderBroker.DoCanAmend(const aOrder: TsgcTraderOrder): Boolean;
begin
  Result := bcAmend in FCapabilities;
end;

procedure TsgcTraderBroker.DoAmendCmd(const aClientOrderId, aNewClientOrderId
  : string; const aNewPrice, aNewQty: TsgcTraderDecimal);
var
  vOrder, vNew: TsgcTraderOrder;
begin
  if not FOrders.TryGetByClientId(aClientOrderId, vOrder) then
  begin
    DoMessage(bekError, '', 'Amend: unknown order ' + aClientOrderId);
    Exit;
  end;
  if not(vOrder.Status in [tosNew, tosPartiallyFilled]) then
  begin
    DoMessage(bekError, vOrder.Symbol, 'Amend: order ' + aClientOrderId + ' is '
      + sgcTraderEnumToStr(vOrder.Status));
    Exit;
  end;
  vNew := vOrder;
  vNew.Price := aNewPrice;
  vNew.Qty := aNewQty;
  if DoCanAmend(vOrder) then
  begin
    if not DoRiskCheck(vNew, True) then
      Exit;
    try
      DoSendAmend(vOrder, aNewPrice, aNewQty);
    except
      on E: Exception do
        DoMessage(bekError, vOrder.Symbol, 'Amend ' + aClientOrderId + ': ' +
          E.Message);
    end;
    Exit;
  end;
  vNew.ClientOrderId := aNewClientOrderId;
  vNew.ExchangeOrderId := '';
  vNew.FilledQty := TsgcTraderDecimal.Zero;
  vNew.AvgFillPrice := TsgcTraderDecimal.Zero;
  vNew.RejectReason := '';
  // registered first: a paper broker may confirm the cancel synchronously
  FPendingReplace.AddOrSetValue(aClientOrderId, vNew);
  if not DoCancelOrder(vOrder) then
    FPendingReplace.Remove(aClientOrderId);
end;

function TsgcTraderBroker.DoCancelOrder(const aOrder: TsgcTraderOrder): Boolean;
var
  vOrder: TsgcTraderOrder;
begin
  Result := FOrders.RequestCancel(aOrder.ClientOrderId);
  if not Result then
  begin
    DoMessage(bekError, aOrder.Symbol, 'Order ' + aOrder.ClientOrderId +
      ' cannot be canceled');
    Exit;
  end;
  if not FOrders.TryGetByClientId(aOrder.ClientOrderId, vOrder) then
    vOrder := aOrder;
  try
    DoSendCancel(vOrder);
  except
    on E: Exception do
    begin
      FOrders.OnCancelRejected(vOrder.ClientOrderId);
      DoMessage(bekError, vOrder.Symbol, 'Cancel ' + vOrder.ClientOrderId + ': '
        + E.Message);
      Result := False;
    end;
  end;
end;

procedure TsgcTraderBroker.DoCancelCmd(const aClientOrderId: string;
aQuiet: Boolean);
var
  vOrder: TsgcTraderOrder;
begin
  if not FOrders.TryGetByClientId(aClientOrderId, vOrder) then
  begin
    if not aQuiet then
      DoMessage(bekError, '', 'Cancel: unknown order ' + aClientOrderId);
    Exit;
  end;
  case vOrder.Status of
    tosNew, tosPartiallyFilled:
      DoCancelOrder(vOrder);
    tosPendingNew:
      FCancelOnAck.AddOrSetValue(aClientOrderId, True);
  else
    if not aQuiet then
      DoMessage(bekInfo, vOrder.Symbol, 'Cancel: order ' + aClientOrderId +
        ' is ' + sgcTraderEnumToStr(vOrder.Status));
  end;
end;

procedure TsgcTraderBroker.DoCancelAllCmd(const aSymbol: string);
var
  vOpen, vLive: TArray<TsgcTraderOrder>;
  vSent: Boolean;
  i: Integer;
begin
  vOpen := FOrders.OpenOrders;
  vLive := nil;
  for i := 0 to High(vOpen) do
    if (aSymbol = '') or SameText(vOpen[i].Symbol, aSymbol) then
    begin
      if vOpen[i].Status in [tosNew, tosPartiallyFilled] then
        vLive := vLive + [vOpen[i]]
      else
        DoCancelCmd(vOpen[i].ClientOrderId, True);
    end;
  if Length(vLive) = 0 then
    Exit;
  try
    vSent := DoSendCancelAll(aSymbol, vLive);
  except
    on E: Exception do
    begin
      DoMessage(bekError, aSymbol, 'Cancel all: ' + E.Message);
      vSent := False;
    end;
  end;
  // the venue answers come back as commands, after this one
  for i := 0 to High(vLive) do
    if vSent then
      FOrders.RequestCancel(vLive[i].ClientOrderId)
    else
      DoCancelCmd(vLive[i].ClientOrderId, True);
end;

procedure TsgcTraderBroker.DoReconcileQueryAnswer(const aClientOrderId,
  aFailure: string);
var
  vOrder: TsgcTraderOrder;
begin
  if (FReconcileQueries.Count = 0) or (aClientOrderId = '') then
    Exit;
  if FOrders.TryGetByClientId(aClientOrderId, vOrder) and
    (vOrder.Status = tosUnknown) then
  begin
    // an update that did not apply keeps waiting (answer or timeout)
    if aFailure <> '' then
      DoReconcileQueryDone(aClientOrderId, aFailure);
  end
  else
    DoReconcileQueryDone(aClientOrderId, '');
end;

procedure TsgcTraderBroker.DoReconcileQueryDone(const aClientOrderId,
  aError: string);
begin
  if FReconcileQueries.Count = 0 then
    Exit;
  if FReconcileQueryGen <> FReconcileGen then
  begin
    // a reconnect made that reconcile stale
    FReconcileQueries.Clear;
    Exit;
  end;
  if aClientOrderId = '' then
    FReconcileQueries.Clear
  else if FReconcileQueries.ContainsKey(aClientOrderId) then
    FReconcileQueries.Remove(aClientOrderId)
  else
    Exit;
  if (aError <> '') and (FReconcileQueryError = '') then
    FReconcileQueryError := aError;
  if FReconcileQueries.Count = 0 then
    DoReconcileDone(FReconcileQueryError = '', FReconcileQueryError);
end;

procedure TsgcTraderBroker.DoReconcileDone(aSuccess: Boolean;
const aReason: string);
begin
  FSession.ReconcileDone(aSuccess, aReason);
  if not(aSuccess and FKillSwitchActive) then
    Exit;
  if not FRisk.IsLocked then
  begin
    // the user unlocked trading: the kill switch is over
    FKillSwitchActive := False;
    // ... unless a new kill switch locked it again meanwhile
    if not FRisk.IsLocked then
      Exit;
    FKillSwitchActive := True;
  end;
  DoMessage(bekInfo, '',
    'Kill switch: canceling the open orders found by the reconcile');
  CancelAll('');
end;

procedure TsgcTraderBroker.DoSetLeverageCmd(const aSymbol: string;
aLeverage: Integer);
begin
  if not(bcLeverage in FCapabilities) then
  begin
    DoMessage(bekError, aSymbol, 'Leverage is not supported by ' + FBrokerId);
    Exit;
  end;
  try
    DoSetLeverage(aSymbol, aLeverage);
  except
    on E: Exception do
      DoMessage(bekError, aSymbol, 'Set leverage: ' + E.Message);
  end;
end;

procedure TsgcTraderBroker.DoSetMarginModeCmd(const aSymbol: string;
aMode: TsgcTraderMarginMode);
begin
  if not(bcMarginMode in FCapabilities) then
  begin
    DoMessage(bekError, aSymbol, 'Margin mode is not supported by ' +
      FBrokerId);
    Exit;
  end;
  try
    DoSetMarginMode(aSymbol, aMode);
  except
    on E: Exception do
      DoMessage(bekError, aSymbol, 'Set margin mode: ' + E.Message);
  end;
end;

procedure TsgcTraderBroker.DoPublicConnectedCmd;
begin
  FSession.PublicConnected;
  // ... the connect counts as liveness: after a start or a reconnect the
  // ... venue has a full silence window to deliver the first data; a paper
  // ... broker on this market data runs this command too
  FSession.PublicMessage(0);
  FPublicUp := True;
  FStale := False;
  Inc(FPublicConnects);
  if FPublicConnects > 1 then
    DoResubscribeAll;
  if FMarketTap <> nil then
    FMarketTap.NotifyPublicConnected;
end;

procedure TsgcTraderBroker.DoPublicDisconnectedCmd;
var
  vPair: TPair<string, TsgcTraderOrderBook>;
begin
  FSession.PublicDisconnected;
  FPublicUp := False;
  if FMarketTap <> nil then
    FMarketTap.NotifyPublicDisconnected;
  // a book is never shown as valid while its stream is down
  for vPair in FBooks do
  begin
    vPair.Value.ResetForResync;
    DoMarkDirty(bekBookChanged, vPair.Key, CS_NO_INTERVAL, vPair.Value.Version);
  end;
end;

procedure TsgcTraderBroker.DoPrivateReadyCmd;
begin
  FSession.PrivateReady;
  Inc(FReconcileGen);
  FSession.ReconcileStarted;
  try
    DoReconcile(FReconcileGen);
  except
    on E: Exception do
    begin
      FSession.ReconcileDone(False, E.Message);
      DoMessage(bekError, '', 'Reconcile: ' + E.Message);
    end;
  end;
end;

{ session notifications }

procedure TsgcTraderBroker.NotifyPublicConnected;
begin
  DoRunEngine(DoPublicConnectedCmd);
end;

procedure TsgcTraderBroker.NotifyPublicDisconnected;
begin
  DoRunEngine(DoPublicDisconnectedCmd);
end;

procedure TsgcTraderBroker.DoPublicStaleCmd;
begin
  if not FPublicUp then
    Exit;
  // ... one notice for each silence: the housekeeping may have sent it
  if not FStale then
    DoSessionEvent('Market data stale');
  FStale := True;
  // ... a paper broker on this market data reports it too
  if FMarketTap <> nil then
    FMarketTap.NotifyPublicStale;
  DoPublicDisconnectedCmd;
end;

procedure TsgcTraderBroker.NotifyPublicStale;
begin
  DoRunEngine(DoPublicStaleCmd);
end;

procedure TsgcTraderBroker.NotifyPublicDegraded(const aReason: string);
var
  vReason: string;
begin
  vReason := aReason;
  DoRunEngine(procedure
    begin
      FSession.PublicDegraded(vReason);
      if FMarketTap <> nil then
        FMarketTap.NotifyPublicDegraded(vReason);
    end);
end;

procedure TsgcTraderBroker.NotifyPublicRestored;
begin
  DoRunEngine(procedure
    begin
      FSession.PublicRestored;
      if FMarketTap <> nil then
        FMarketTap.NotifyPublicRestored;
    end);
end;

procedure TsgcTraderBroker.NotifyPrivateConnected;
begin
  DoRunEngine(procedure
    begin
      // a new connection makes an in-flight reconcile stale, even when the
      // disconnect of the old connection was never reported
      Inc(FReconcileGen);
      FSession.PrivateConnected;
    end);
end;

procedure TsgcTraderBroker.NotifyAuthenticated;
begin
  DoRunEngine(procedure
    begin
      DoMessage(bekInfo, '', 'Authenticated');
    end);
end;

procedure TsgcTraderBroker.NotifyPrivateReady;
begin
  DoRunEngine(DoPrivateReadyCmd);
end;

procedure TsgcTraderBroker.NotifyPrivateDisconnected;
begin
  DoRunEngine(procedure
    begin
      // an in flight reconcile is stale from now on
      Inc(FReconcileGen);
      FSession.PrivateDisconnected;
    end);
end;

procedure TsgcTraderBroker.NotifyAuthFailed(const aReason: string);
var
  vReason: string;
begin
  vReason := aReason;
  DoRunEngine(procedure
    begin
      Inc(FReconcileGen);
      FSession.AuthFailed(vReason);
    end);
end;

procedure TsgcTraderBroker.NotifyPublicMessage(aExchangeTimeMs: Int64);
var
  vTap: TsgcTraderBroker;
begin
  FSession.PublicMessage(aExchangeTimeMs);
  // ... liveness only: the latency belongs to the clock of this broker
  vTap := FMarketTap;
  if vTap <> nil then
    vTap.FSession.PublicMessage(0);
end;

procedure TsgcTraderBroker.NotifyServerTime(aLocalSendMs, aServerMs,
  aLocalRecvMs: Int64);
begin
  FClock.AddSample(aLocalSendMs, aServerMs, aLocalRecvMs);
  // ... the session corrects the exchange event times with the offset at
  // ... once, not only when the hub reads the status
  if FClock.HasSync then
  begin
    FSession.ClockOffsetMs := FClock.Offset;
    sgcTraderLog.Info('Broker',
      '%s server time sync: offset %d ms, round trip %d ms',
      [FBrokerId, FClock.Offset, aLocalRecvMs - aLocalSendMs]);
  end;
end;

{ apply, engine worker only }

function TsgcTraderBroker.SupportedOrderKinds: TsgcTraderOrderKinds;
begin
  Result := [Low(TsgcTraderOrderKind) .. High(TsgcTraderOrderKind)];
end;

procedure TsgcTraderBroker.ApplyInstruments(const aInstruments
  : array of TsgcTraderInstrument);
var
  vEvent: TsgcTraderBrokerEvent;
  vTap: TsgcTraderBroker;
  vCopy: TArray<TsgcTraderInstrument>;
  i: Integer;
  vKey: string;
  vSub: TSubscription;
  vPending: TArray<TPendingCandles>;
  vItem: TsgcTraderInstrument;
  vKinds: TsgcTraderOrderKinds;
  vInstrument: TsgcTraderInstrument;
begin
  DoCheckEngine;
  vKinds := SupportedOrderKinds;
  for i := 0 to High(aInstruments) do
  begin
    vItem := aInstruments[i];
    if vItem.OrderKinds = [] then
      vItem.OrderKinds := vKinds
    else
      vItem.OrderKinds := vItem.OrderKinds * vKinds;
    FInstruments.AddOrUpdate(vItem);
  end;
  // the first instruments: send what failed or waited for them
  if not FInstrumentsApplied and (Length(aInstruments) > 0) then
  begin
    FInstrumentsApplied := True;
    // one for a symbol they do not list waits for the grace: the screen
    // subscribed its first symbols before the venue listed any and moves to
    // listed ones, what is still wanted then is sent or refused once
    // (DoSendHeld)
    for vKey in FSubs.Keys.ToArray do
      if FSubs.TryGetValue(vKey, vSub) and vSub.Failed then
      begin
        if FInstruments.TryGet(FBrokerId, vSub.Symbol, vInstrument) then
          DoSendHeldSub(vKey, vSub)
        else
          FHeldDueMs := FClock.LocalNow + CS_SGCTRADER_BROKER_HELD_GRACE_MS;
      end;
    vPending := FPendingCandles;
    FPendingCandles := nil;
    for i := 0 to High(vPending) do
      if FInstruments.TryGet(FBrokerId, vPending[i].Symbol, vInstrument) then
        DoRequestCandlesCmd(vPending[i].Symbol, vPending[i].Interval,
          vPending[i].EndTime, vPending[i].Count)
      else
      begin
        FHeldCandles := FHeldCandles + [vPending[i]];
        FHeldDueMs := FClock.LocalNow + CS_SGCTRADER_BROKER_HELD_GRACE_MS;
      end;
  end;
  if FMarketTap <> nil then
  begin
    vTap := FMarketTap;
    SetLength(vCopy, Length(aInstruments));
    for i := 0 to High(aInstruments) do
    begin
      vCopy[i] := aInstruments[i];
      vCopy[i].BrokerId := vTap.FBrokerId;
    end;
    vTap.PostCommand(procedure
      begin
        vTap.ApplyInstruments(vCopy);
      end);
  end;
  vEvent := Default (TsgcTraderBrokerEvent);
  vEvent.Kind := bekInstrumentsLoaded;
  vEvent.Version := Length(aInstruments);
  FEvents.Push(vEvent, True);
end;

procedure TsgcTraderBroker.ApplyBookSnapshot(const aSymbol: string;
const aBids, aAsks: array of TsgcTraderBookLevel; aSeq, aEventTime: Int64);
var
  vBook: TsgcTraderOrderBook;
begin
  DoCheckEngine;
  vBook := DoFindBook(aSymbol);
  if vBook = nil then
    Exit;
  vBook.ApplySnapshot(aBids, aAsks, aSeq, aEventTime);
  DoMarkDirty(bekBookChanged, aSymbol, CS_NO_INTERVAL, vBook.Version);
end;

procedure TsgcTraderBroker.ApplyBookDelta(const aSymbol: string;
const aBids, aAsks: array of TsgcTraderBookLevel;
const aSeqInfo: TsgcTraderBookSeqInfo);
var
  vBook: TsgcTraderOrderBook;
begin
  DoCheckEngine;
  vBook := DoFindBook(aSymbol);
  if vBook = nil then
    Exit;
  vBook.ApplyDelta(aBids, aAsks, aSeqInfo);
  DoMarkDirty(bekBookChanged, aSymbol, CS_NO_INTERVAL, vBook.Version);
end;

procedure TsgcTraderBroker.ApplyTrade(const aTrade: TsgcTraderTrade);
var
  vRing: TTradeRing;
  vTap: TsgcTraderBroker;
  vTrade: TsgcTraderTrade;
  vStamp: Int64;
begin
  DoCheckEngine;
  FStoreLock.Enter;
  try
    if not FTrades.TryGetValue(aTrade.Symbol, vRing) then
    begin
      vRing := TTradeRing.Create;
      FTrades.Add(aTrade.Symbol, vRing);
    end
    // a frame repeated after a reconnect: stored already, and the market
    // tap (paper fills) must not see it twice either
    else if (aTrade.TradeId <> '') and vRing.Contains(aTrade.TradeId,
      CS_SGCTRADER_BROKER_TRADES_DEDUP) then
      Exit;
    vRing.Add(aTrade);
  finally
    FStoreLock.Leave;
  end;
  if FMarketTap <> nil then
  begin
    vTap := FMarketTap;
    vTrade := aTrade;
    vStamp := FCurStampMs;
    vTap.PostCommand(procedure
      begin
        vTap.FCurStampMs := vStamp;
        try
          vTap.ApplyTrade(vTrade);
          vTap.DoTapTrade(vTrade);
        finally
          vTap.FCurStampMs := 0;
        end;
      end);
  end;
  DoMarkDirty(bekTrades, aTrade.Symbol, CS_NO_INTERVAL, 0);
end;

procedure TsgcTraderBroker.ApplyTicker(const aTicker: TsgcTraderTicker);
begin
  DoCheckEngine;
  // a market tap gets the newest ticker once per publish (DoPublish)
  FStoreLock.Enter;
  try
    FTickers.AddOrSetValue(aTicker.Symbol, aTicker);
  finally
    FStoreLock.Leave;
  end;
  DoMarkDirty(bekTicker, aTicker.Symbol, CS_NO_INTERVAL, 0);
end;

procedure TsgcTraderBroker.ApplyCandle(const aSymbol: string;
aInterval: TsgcTraderInterval; const aCandle: TsgcTraderCandle);
var
  vSeries: TsgcTraderCandleSeries;
  vVersion: Int64;
  vTap: TsgcTraderBroker;
  vSymbol: string;
  vInterval: TsgcTraderInterval;
  vCandle: TsgcTraderCandle;
  vStamp: Int64;
begin
  DoCheckEngine;
  if FMarketTap <> nil then
  begin
    vTap := FMarketTap;
    vSymbol := aSymbol;
    vInterval := aInterval;
    vCandle := aCandle;
    vStamp := FCurStampMs;
    vTap.PostCommand(procedure
      begin
        vTap.FCurStampMs := vStamp;
        try
          vTap.ApplyCandle(vSymbol, vInterval, vCandle);
        finally
          vTap.FCurStampMs := 0;
        end;
      end);
  end;
  vSeries := DoGetSeries(aSymbol, aInterval, True);
  vVersion := vSeries.Version;
  vSeries.ApplyLive(aCandle);
  if vSeries.Version <> vVersion then
    DoMarkDirty(bekCandles, aSymbol, aInterval, vSeries.Version);
end;

procedure TsgcTraderBroker.ApplyCandleHistory(const aSymbol: string;
aInterval: TsgcTraderInterval; const aCandles: array of TsgcTraderCandle);
var
  vSeries: TsgcTraderCandleSeries;
  vVersion: Int64;
  vTap: TsgcTraderBroker;
  vSymbol: string;
  vInterval: TsgcTraderInterval;
  vCandles: TArray<TsgcTraderCandle>;
  i: Integer;
begin
  DoCheckEngine;
  if FMarketTap <> nil then
  begin
    vTap := FMarketTap;
    vSymbol := aSymbol;
    vInterval := aInterval;
    SetLength(vCandles, Length(aCandles));
    for i := 0 to High(aCandles) do
      vCandles[i] := aCandles[i];
    vTap.PostCommand(procedure
      begin
        vTap.ApplyCandleHistory(vSymbol, vInterval, vCandles);
      end);
  end;
  vSeries := DoGetSeries(aSymbol, aInterval, True);
  vVersion := vSeries.Version;
  vSeries.MergeHistory(aCandles);
  if vSeries.Version <> vVersion then
    DoMarkDirty(bekCandles, aSymbol, aInterval, vSeries.Version);
end;

procedure TsgcTraderBroker.ApplyOrderUpdate(const aOrder: TsgcTraderOrder);
begin
  DoCheckEngine;
  FOrders.OnUpdate(aOrder);
  DoReconcileQueryAnswer(aOrder.ClientOrderId, '');
end;

procedure TsgcTraderBroker.ApplyOrderExchangeId(const aClientOrderId,
  aExchangeOrderId: string);
begin
  DoCheckEngine;
  FOrders.OnExchangeIdChanged(aClientOrderId, aExchangeOrderId);
end;

procedure TsgcTraderBroker.ApplyOrderAck(const aClientOrderId, aExchangeOrderId
  : string; aTime: Int64);
begin
  DoCheckEngine;
  FOrders.OnAck(aClientOrderId, aExchangeOrderId, aTime);
end;

procedure TsgcTraderBroker.ApplyOrderReject(const aClientOrderId,
  aReason: string);
begin
  DoCheckEngine;
  FOrders.OnReject(aClientOrderId, aReason);
  DoReconcileQueryAnswer(aClientOrderId, '');
end;

procedure TsgcTraderBroker.ApplyCancelReject(const aClientOrderId,
  aReason: string);
begin
  DoCheckEngine;
  if FOrders.OnCancelRejected(aClientOrderId) and (aReason <> '') then
    DoMessage(bekError, '', 'Cancel ' + aClientOrderId + ' rejected: '
      + aReason);
end;

procedure TsgcTraderBroker.ApplyOrderNotFound(const aClientOrderId,
  aReason: string);
var
  vOrder: TsgcTraderOrder;
begin
  DoCheckEngine;
  if FOrders.TryGetByClientId(aClientOrderId, vOrder) and
    (vOrder.Status = tosUnknown) then
  begin
    if vOrder.ExchangeOrderId = '' then
      // never acknowledged: the venue never got it
      FOrders.OnReject(aClientOrderId, aReason)
    else
    begin
      // acknowledged before: it ended at the venue with the fills known here
      vOrder.Status := tosCanceled;
      FOrders.OnUpdate(vOrder);
      DoMessage(bekInfo, vOrder.Symbol, 'Order ' + aClientOrderId +
        ' is not known by the venue, canceled: ' + aReason);
    end;
  end;
  DoReconcileQueryAnswer(aClientOrderId, 'Order ' + aClientOrderId +
    ' is not known by the venue: ' + aReason);
end;

procedure TsgcTraderBroker.ApplyQueryFailed(const aClientOrderId,
  aReason: string);
var
  vOrder: TsgcTraderOrder;
  vText: string;
begin
  DoCheckEngine;
  vText := 'Query order ' + aClientOrderId + ': ' + aReason;
  if FOrders.TryGetByClientId(aClientOrderId, vOrder) then
    DoMessage(bekError, vOrder.Symbol, vText)
  else
    DoMessage(bekError, '', vText);
  DoReconcileQueryAnswer(aClientOrderId, vText);
end;

procedure TsgcTraderBroker.ApplyFill(const aFill: TsgcTraderFill);
var
  vEvent: TsgcTraderBrokerEvent;
begin
  DoCheckEngine;
  if not FOrders.OnFill(aFill) then
    Exit;
  vEvent := Default (TsgcTraderBrokerEvent);
  vEvent.Kind := bekFill;
  vEvent.Symbol := aFill.Symbol;
  vEvent.Version := FOrders.Version;
  vEvent.Fill := aFill;
  FEvents.Push(vEvent, True);
end;

procedure TsgcTraderBroker.ApplyPosition(const aPosition: TsgcTraderPosition);
begin
  DoCheckEngine;
  FStoreLock.Enter;
  try
    if aPosition.Qty.IsZero then
      FPositions.Remove(aPosition.Symbol)
    else
      FPositions.AddOrSetValue(aPosition.Symbol, aPosition);
  finally
    FStoreLock.Leave;
  end;
  DoMarkDirty(bekPosition, aPosition.Symbol, CS_NO_INTERVAL, 0);
end;

procedure TsgcTraderBroker.ApplyBalance(const aBalance: TsgcTraderBalance);
begin
  DoCheckEngine;
  FStoreLock.Enter;
  try
    FBalances.AddOrSetValue(aBalance.Asset, aBalance);
  finally
    FStoreLock.Leave;
  end;
  DoMarkDirty(bekBalance, aBalance.Asset, CS_NO_INTERVAL, 0);
end;

procedure TsgcTraderBroker.ApplyFunding(const aFunding: TsgcTraderFunding);
var
  vTap: TsgcTraderBroker;
  vFunding: TsgcTraderFunding;
  vStamp: Int64;
begin
  DoCheckEngine;
  if FMarketTap <> nil then
  begin
    vTap := FMarketTap;
    vFunding := aFunding;
    vStamp := FCurStampMs;
    vTap.PostCommand(procedure
      begin
        vTap.FCurStampMs := vStamp;
        try
          vTap.ApplyFunding(vFunding);
          vTap.DoTapFunding(vFunding);
        finally
          vTap.FCurStampMs := 0;
        end;
      end);
  end;
  FStoreLock.Enter;
  try
    FFundings.AddOrSetValue(aFunding.Symbol, aFunding);
  finally
    FStoreLock.Leave;
  end;
  DoMarkDirty(bekTicker, aFunding.Symbol, CS_NO_INTERVAL, 0);
end;

procedure TsgcTraderBroker.CompleteReconcile(aGeneration: Integer;
aSuccess: Boolean; const aOpenOrders: array of TsgcTraderOrder;
const aPositions: array of TsgcTraderPosition;
const aBalances: array of TsgcTraderBalance; const aReason: string);
var
  vUnknown: TArray<TsgcTraderOrder>;
  i: Integer;
  vWait: Boolean;
begin
  DoCheckEngine;
  if aGeneration <> FReconcileGen then
  begin
    DoMessage(bekInfo, '', 'reconcile of an old connection discarded');
    Exit;
  end;
  if aSuccess then
  begin
    vUnknown := FOrders.Reconcile(aOpenOrders, True);
    FStoreLock.Enter;
    try
      FPositions.Clear;
      for i := 0 to High(aPositions) do
        if not aPositions[i].Qty.IsZero then
          FPositions.AddOrSetValue(aPositions[i].Symbol, aPositions[i]);
      FBalances.Clear;
      for i := 0 to High(aBalances) do
        FBalances.AddOrSetValue(aBalances[i].Asset, aBalances[i]);
    finally
      FStoreLock.Leave;
    end;
    DoMarkDirty(bekPosition, '', CS_NO_INTERVAL, 0);
    DoMarkDirty(bekBalance, '', CS_NO_INTERVAL, 0);
    // ReconcileDone waits for the answers of these queries (Adapter rules)
    FReconcileQueries.Clear;
    FReconcileQueryGen := FReconcileGen;
    FReconcileQuerySince := FClock.LocalNow;
    FReconcileQueryError := '';
    for i := 0 to High(vUnknown) do
      if vUnknown[i].ClientOrderId <> '' then
        FReconcileQueries.AddOrSetValue(vUnknown[i].ClientOrderId, True);
    vWait := FReconcileQueries.Count > 0;
    for i := 0 to High(vUnknown) do
    begin
      try
        DoQueryOrder(vUnknown[i]);
      except
        on E: Exception do
          ApplyQueryFailed(vUnknown[i].ClientOrderId, E.Message);
      end;
    end;
    if vWait then
      Exit;
  end;
  DoReconcileDone(aSuccess, aReason);
end;

{ UI accessors }

function TsgcTraderBroker.Book(const aSymbol: string): TsgcTraderOrderBook;
begin
  FStoreLock.Enter;
  try
    if not FBooks.TryGetValue(aSymbol, Result) then
      Result := nil;
  finally
    FStoreLock.Leave;
  end;
end;

function TsgcTraderBroker.Candles(const aSymbol: string;
aInterval: TsgcTraderInterval): TsgcTraderCandleSeries;
begin
  Result := DoGetSeries(aSymbol, aInterval, False);
end;

function TsgcTraderBroker.TryGetTicker(const aSymbol: string;
out aTicker: TsgcTraderTicker): Boolean;
begin
  FStoreLock.Enter;
  try
    Result := FTickers.TryGetValue(aSymbol, aTicker);
  finally
    FStoreLock.Leave;
  end;
end;

function TsgcTraderBroker.TryGetFunding(const aSymbol: string;
out aFunding: TsgcTraderFunding): Boolean;
begin
  FStoreLock.Enter;
  try
    Result := FFundings.TryGetValue(aSymbol, aFunding);
  finally
    FStoreLock.Leave;
  end;
end;

function TsgcTraderBroker.Positions: TArray<TsgcTraderPosition>;
begin
  FStoreLock.Enter;
  try
    Result := FPositions.Values.ToArray;
  finally
    FStoreLock.Leave;
  end;
end;

function TsgcTraderBroker.Balances: TArray<TsgcTraderBalance>;
begin
  FStoreLock.Enter;
  try
    Result := FBalances.Values.ToArray;
  finally
    FStoreLock.Leave;
  end;
end;

function TsgcTraderBroker.RecentTrades(const aSymbol: string; aMax: Integer)
  : TArray<TsgcTraderTrade>;
var
  vRing: TTradeRing;
begin
  Result := nil;
  FStoreLock.Enter;
  try
    if FTrades.TryGetValue(aSymbol, vRing) then
      Result := vRing.Copy(aMax);
  finally
    FStoreLock.Leave;
  end;
end;

{ TsgcTraderStreamPacer }

constructor TsgcTraderStreamPacer.Create(aMaxMessages, aWindowMs,
  aMaxBatch: Integer; const aSend: TsgcTraderStreamSend;
const aTimeSource: TsgcTraderTimeSource);
begin
  inherited Create;
  if (aMaxMessages < 1) or (aWindowMs < 1) or (aMaxBatch < 1) or
    not Assigned(aSend) then
    raise EArgumentException.Create('stream pacer: invalid argument');
  FMaxMessages := aMaxMessages;
  FWindowMs := aWindowMs;
  FMaxBatch := aMaxBatch;
  FSend := aSend;
  FTimeSource := aTimeSource;
  if not Assigned(FTimeSource) then
    FTimeSource := sgcTraderUtcNowMs;
  FTimes := TQueue<Int64>.Create;
  FSub := TList<string>.Create;
  FUnsub := TList<string>.Create;
end;

destructor TsgcTraderStreamPacer.Destroy;
begin
  FUnsub.Free;
  FSub.Free;
  FTimes.Free;
  inherited;
end;

function TsgcTraderStreamPacer.Subscribe(const aName: string): Boolean;
var
  i: Integer;
begin
  i := FUnsub.IndexOf(aName);
  Result := i >= 0;
  if Result then
    FUnsub.Delete(i)
  else if FSub.IndexOf(aName) < 0 then
    FSub.Add(aName);
end;

procedure TsgcTraderStreamPacer.Unsubscribe(const aName: string;
aHeld: Boolean);
var
  i: Integer;
begin
  i := FSub.IndexOf(aName);
  if i >= 0 then
    FSub.Delete(i)
  else if aHeld and (FUnsub.IndexOf(aName) < 0) then
    FUnsub.Add(aName);
end;

procedure TsgcTraderStreamPacer.Clear;
begin
  FSub.Clear;
  FUnsub.Clear;
end;

procedure TsgcTraderStreamPacer.Charge(aMessages: Integer);
var
  vNow: Int64;
  i: Integer;
begin
  vNow := FTimeSource();
  for i := 1 to aMessages do
    FTimes.Enqueue(vNow);
end;

procedure TsgcTraderStreamPacer.DoTrim(aNow: Int64);
begin
  while (FTimes.Count > 0) and (aNow - FTimes.Peek >= FWindowMs) do
    FTimes.Dequeue;
end;

function TsgcTraderStreamPacer.DoTake(aList: TList<string>): TArray<string>;
var
  vCount, i: Integer;
begin
  vCount := aList.Count;
  if vCount > FMaxBatch then
    vCount := FMaxBatch;
  SetLength(Result, vCount);
  for i := 0 to vCount - 1 do
    Result[i] := aList[i];
  aList.DeleteRange(0, vCount);
end;

function TsgcTraderStreamPacer.Flush: Integer;
var
  vNow: Int64;
  vSubscribe: Boolean;
  vNames: TArray<string>;
begin
  Result := 0;
  if FSub.Count + FUnsub.Count = 0 then
    Exit;
  vNow := FTimeSource();
  DoTrim(vNow);
  while (FSub.Count + FUnsub.Count > 0) and (FTimes.Count < FMaxMessages) do
  begin
    // the unsubscribes first: they free streams of the per connection limit
    vSubscribe := FUnsub.Count = 0;
    if vSubscribe then
      vNames := DoTake(FSub)
    else
      vNames := DoTake(FUnsub);
    FTimes.Enqueue(vNow);
    Inc(Result);
    // out of the queue before the send: a failed send is not repeated
    FSend(vSubscribe, vNames);
  end;
end;

function TsgcTraderStreamPacer.PendingCount: Integer;
begin
  Result := FSub.Count + FUnsub.Count;
end;

{ TsgcTraderRetiredSinks }

constructor TsgcTraderRetiredSinks.Create;
begin
  inherited Create;
  FEntries := TList<TEntry>.Create;
end;

destructor TsgcTraderRetiredSinks.Destroy;
var
  i: Integer;
begin
  // ... the destructor of a sink waits for the threads of its client
  for i := 0 to FEntries.Count - 1 do
    FEntries[i].Sink.Free;
  FEntries.Free;
  inherited;
end;

procedure TsgcTraderRetiredSinks.Add(aSink: TObject;
const aStopped: TsgcTraderSinkStopped);
var
  vEntry: TEntry;
begin
  vEntry.Sink := aSink;
  vEntry.Stopped := aStopped;
  vEntry.Seen := False;
  vEntry.StoppedMs := 0;
  FEntries.Add(vEntry);
end;

function TsgcTraderRetiredSinks.GetCount: Integer;
begin
  Result := FEntries.Count;
end;

procedure TsgcTraderRetiredSinks.Sweep(aNowMs: Int64);
var
  i: Integer;
  vEntry: TEntry;
begin
  for i := FEntries.Count - 1 downto 0 do
  begin
    vEntry := FEntries[i];
    if not vEntry.Stopped() then
      // ... its stop has not completed: it stays
      vEntry.Seen := False
    else if not vEntry.Seen then
    begin
      vEntry.Seen := True;
      vEntry.StoppedMs := aNowMs;
    end
    else if aNowMs - vEntry.StoppedMs >= CS_SGCTRADER_BROKER_RETIRED_GRACE_MS
    then
    begin
      FEntries.Delete(i);
      vEntry.Sink.Free;
      Continue;
    end;
    FEntries[i] := vEntry;
  end;
end;

{ TsgcTraderWSClient }

function TsgcTraderWSClient.Idle: Boolean;
begin
  Result := (TInterlocked.CompareExchange(FRequest, 0, 0) and 1) = 0;
end;

procedure TsgcTraderWSClient.Request(aActive: Boolean);
begin
  // ... set before the client thread exists: its result is checked against
  // ... the last request
  if aActive then
  begin
    TInterlocked.Exchange(FRequest, 3);
    Start;
  end
  else
  begin
    TInterlocked.Exchange(FRequest, 1);
    Stop;
  end;
end;

procedure TsgcTraderWSClient.SetActive(const Value: Boolean);
var
  vRequest: Integer;
begin
  try
    inherited;
  finally
    // ... a client thread ends here, it only leaves the critical section of
    // ... the component afterwards; it answers the last request when it
    // ... applied the state that one asked for, a later request of the other
    // ... kind stays in flight until its own thread comes
    if TThread.CurrentThread is TClientThread then
      repeat
        vRequest := TInterlocked.CompareExchange(FRequest, 0, 0);
        if ((vRequest and 1) = 0) or (((vRequest and 2) <> 0) <> Value) then
          Break;
      until TInterlocked.CompareExchange(FRequest, vRequest and not 1, vRequest)
        = vRequest;
  end;
end;

function TsgcTraderWSClient.WaitIdle(aTimeoutMs: Integer): Boolean;
var
  vEnd: UInt64;
begin
  // ... a deadline: one Sleep(10) lasts a timer tick (about 15.6 ms), so a
  // ... count of sleeps would wait half as long again
  vEnd := TThread.GetTickCount64 + UInt64(aTimeoutMs);
  while not Idle and (TThread.GetTickCount64 < vEnd) do
    Sleep(10);
  Result := Idle;
end;

end.
