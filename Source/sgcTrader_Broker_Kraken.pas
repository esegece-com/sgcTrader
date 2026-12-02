{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Broker_Kraken;

{$I sgcVer.inc}
{ Kraken Spot adapter, public half (market data, no keys).

  - REST (api.kraken.com, a TsgcHTTP_API_Kraken_Rest per REST worker):
  /0/public/Time (one clock sample, the venue answers whole seconds),
  /0/public/AssetPairs (instruments, the altname map and the precisions of
  the book checksum), /0/public/OHLC (candles). OHLC answers the most recent
  720 bars of an interval and cannot page back
  (https://docs.kraken.com/api-reference/market-data/get-ohlc-data): a
  request older than those bars ends with the bekInfo "Candles: no more
  history" and no request is resent.
  - WebSocket v2 (wss://ws.kraken.com/v2, a TsgcWS_API_Kraken_V2 without
  ApiKey on a TsgcWebSocketClient): book (depth 100), trade, ticker and
  ohlc. Every message reaches the engine raw (RawMessages) and the adapter
  sends every subscription again on each new connection (the component
  Resubscribe is off). Keepalive: the component pings every 20 s, the venue
  sends a heartbeat every second when nothing else is sent.
  - Book: bspKrakenV2 (sgcTrader_OrderBook): the snapshot of a subscribe
  replaces the book, updates apply in arrival order, the book is cut to the
  subscribed depth and the CRC32 of the top 10 is verified after every
  message; a mismatch unsubscribes and subscribes the book again, which
  brings a new snapshot
  (https://docs.kraken.com/exchange/guides/websockets/book-checksum-v2). A
  disconnect clears every book until the next snapshot.
  - Trades: the snapshot of a subscribe repeats the latest 50 trades; a
  trade_id at or below the last one applied is dropped.
  - Private (with SetCredentials): a second TsgcWS_API_Kraken_V2 with the
  ApiKey on wss://ws-auth.kraken.com/v2. Every private connection requests
  a new token with REST GetWebSocketsToken on a REST worker (the component
  would mint one on the calling thread); the token is requested again after
  12 minutes and goes into every private frame. Channels executions
  (snap_orders and snap_trades) and balances. Trading over WS v2 with the
  component methods: add_order with cl_ord_id, amend_order by cl_ord_id (a
  native amend), cancel_order by cl_ord_id, cancel_all; the answers are
  matched to the order by req_id. After both subscribe acks the session is
  ready and the base reconciles: REST OpenOrders (trades=true) and Balance.
  A known order that vanished or timed out is read with QueryOrders by
  cl_ord_id. Fills: one apply once path keyed by order id and trade txid
  (exec_id) for the push and REST; an order whose filled quantity is above
  the applied fills reads its missing trades with QueryTrades (20 txids per
  call, 10 calls at most). reduce_only is for margin positions and is never
  sent on spot. }

interface

uses
  System.SysUtils, System.Classes, System.SyncObjs, System.StrUtils,
  System.Generics.Collections,
  // sgc
  sgcWebSocket_Types, sgcTCP_Classes, sgcWebSocket_Classes,
  sgcWebSocket_Classes_Indy, sgcWebSocket, sgcWebSocket_APIs, sgcHTTP_API,
  sgcHTTP_API_Kraken, sgcWebSocket_API_Kraken, sgcTrader_Decimal,
  sgcTrader_Types, sgcTrader_Instruments, sgcTrader_OrderBook,
  sgcTrader_Candles, sgcTrader_RateLimit, sgcTrader_Clock, sgcTrader_Broker,
  sgcTrader_Timeouts,
  sgcTrader_Kraken_Parse;

const
  { cl_ord_id free text form (the private half may raise it) }
  CS_SGCTRADER_KRAKEN_CLIENT_ID_LEN = 18;
  CS_SGCTRADER_KRAKEN_BOOK_DEPTH = 100;
  { a local limit of the public REST requests (bucket "rest") }
  CS_SGCTRADER_KRAKEN_BUCKET_REST = 'rest';
  CS_SGCTRADER_KRAKEN_REST_PER_WINDOW = 10;
  CS_SGCTRADER_KRAKEN_REST_WINDOW_MS = 10000;
  { reconnect no faster than every 5 s (spot-ws-intro) }
  CS_SGCTRADER_KRAKEN_RECONNECT_FIRST_S = 5;
  CS_SGCTRADER_KRAKEN_RECONNECT_MAX_S = 60;
  CS_SGCTRADER_KRAKEN_PING_S = 20;
  { inbound channels }
  CS_SGCTRADER_KRAKEN_CH_PUBLIC = 'pub';
  CS_SGCTRADER_KRAKEN_CH_PUBLIC_CONN = 'pubconn';
  { conn items }
  CS_SGCTRADER_KRAKEN_CONN_UP = 'up';
  CS_SGCTRADER_KRAKEN_CONN_DOWN = 'down';
  CS_SGCTRADER_KRAKEN_CONN_ERROR = 'error ';
  CS_SGCTRADER_KRAKEN_CONN_CLOSED = 'closed ';
  CS_SGCTRADER_KRAKEN_NO_HISTORY =
    'Candles: no more history (Kraken keeps the last 720 bars)';
  CS_SGCTRADER_KRAKEN_CH_PRIVATE = 'priv';
  CS_SGCTRADER_KRAKEN_CH_PRIVATE_CONN = 'privconn';
  { QueryTrades takes at most 20 txids; at most 10 calls per order }
  CS_SGCTRADER_KRAKEN_TRADES_PER_QUERY = 20;
  CS_SGCTRADER_KRAKEN_MAX_FILL_PAGES = 10;

type
  TsgcTraderBroker_Kraken = class(TsgcTraderBroker)
  private type
    TStreamEntry = record
      Symbol: string;
      WsSymbol: string;
      Stream: TsgcTraderStream;
      Interval: TsgcTraderInterval;
      { the connection holds it (its subscribe was sent) }
      Sent: Boolean;
    end;

    { owns one client and its API component; its socket events reach the
      engine only while its generation is the current one }
    TSink = class
    private
      FBroker: TsgcTraderBroker_Kraken;
      FWS: TsgcWS_API_Kraken_V2;
      FClient: TsgcWebSocketClient;
      FGeneration: Integer;
      { the ws-auth connection: its own generation and channels }
      FPrivate: Boolean;
      function DoCurrent: Boolean;
      function DoChannel(aConn: Boolean): string;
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
    FSink: TSink;
    FRetired: TsgcTraderRetiredSinks;
    FGen: Integer;
    { engine worker only }
    FUp: Boolean;
    FStreams: TDictionary<string, TStreamEntry>;
    { by WS v2 symbol (equal to the unified symbol) }
    FMarkets: TDictionary<string, TsgcTraderKrakenMarket>;
    FLastTradeIds: TDictionary<string, Int64>;
    { by WS symbol: the last live ohlc candle on this connection; a built
      interval adds what its volume grew since the message before }
    FOhlcLast: TDictionary<string, TsgcTraderCandle>;
    FBook: TsgcTraderKrakenBookUpdate;
    function DoWeight: TsgcTraderRateCost;
    function DoFetch(aClient: TObject;
      const aKey, aPath, aParams: string): string;
    function DoErrorText(E: Exception): string;
    function DoRestError(const aWhat, aSymbol: string): TsgcTraderRestError;
    function DoStreamKey(aStream: TsgcTraderStream; const aWsSymbol: string;
      aInterval: TsgcTraderInterval): string;
    function DoCreateSink(aPrivate: Boolean): TSink;
    procedure DoRetire;
    procedure DoRetirePrivate;
    procedure DoSocketPush(const aChannel, aRaw: string; aPrivate: Boolean);

    procedure DoSendAll;
    procedure DoMarkUnsent;
    { Kraken streams one ohlc interval per symbol and connection: the
      smallest interval in use is subscribed, the others are built from it }
    function DoLiveCandleKey(const aWsSymbol: string): string;
    procedure DoUpdateLiveCandles(const aWsSymbol, aOldKey: string);
    procedure DoFoldCandles(const aSymbol, aWsSymbol: string;
      aInterval: TsgcTraderInterval; const aCandles: TArray<TsgcTraderCandle>;
      aSnapshot: Boolean);
    procedure DoApplyPairs(const aPairs: TsgcTraderKrakenPairs);
    procedure DoHandleTrades(const aRaw: string;
      const aMarket: TsgcTraderKrakenMarket);
    procedure DoHandlePublic(const aRaw: string);
    procedure DoHandleConn(const aRaw: string);
  private
    FCredLock: TCriticalSection;
    FApiKey: string;
    FApiSecret: string;
    FPriv: TSink;
    FPrivGen: Integer;
    { engine worker only }
    FPrivUp: Boolean;
    FPrivReady: Boolean;
    FPrivConn: Integer;
    FPendingAcks: Integer;
    FToken: string;
    FTokenMs: Int64;
    FTokenBusy: Boolean;
    FExecSeq: Int64;
    { req_id of a trading request: its kind (a add, m amend, c cancel, x
      cancel all), "|" and the client order ids }
    FReqs: TDictionary<Int64, string>;
    { applied trades (order id:trade txid) and the applied quantity per
      order id }
    FFillIds: TDictionary<string, Boolean>;
    FFillQty: TDictionary<string, TsgcTraderDecimal>;
    { AssetPairs altname (REST descr.pair) to the symbol }
    FAltNames: TDictionary<string, string>;
    function DoFetchPrivate(aClient: TObject; const aKey: string;
      const aCall: TFunc<TsgcHTTP_API_Kraken_Rest, string>): string;
    procedure DoRequestToken(aSubscribe: Boolean);
    procedure DoSubscribePrivate;
    function DoCanTrade: Boolean;
    function DoTradingWS: TsgcWS_API_Kraken_V2;
    procedure DoTrack(const aKind: string; const aIds: array of string);
    function DoClientIdOf(const aExec: TsgcTraderKrakenExec): string;
    function DoMapRest(const aExec: TsgcTraderKrakenExec;
      out aOrder: TsgcTraderOrder): Boolean;
    procedure DoHandlePrivateConn(const aRaw: string);
    procedure DoHandlePrivate(const aRaw: string);
    procedure DoHandleAnswer(const aAnswer: TsgcTraderKrakenAnswer);
    procedure DoHandleExecutions(const aRaw: string);
    procedure DoHandleBalances(const aRaw: string);
    procedure DoApplyFillOnce(const aFill: TsgcTraderFill);
    procedure DoCheckFills(const aOrder: TsgcTraderOrder;
      const aTradeIds: TArray<string>);
    procedure DoFetchFills(const aOrder: TsgcTraderOrder;
      const aTradeIds: TArray<string>);
    procedure DoCancelUnknown(const aClientOrderId, aReason: string);
    procedure DoCancelNotFound(const aClientOrderId, aSymbol: string);
    procedure DoQueryByClientId(const aOrder: TsgcTraderOrder;
      aAfterCancel: Boolean);
  protected
    procedure DoConnectPublic; override;
    procedure DoConnectPrivate; override;
    procedure DoDisconnect; override;
    { the public connection takes stream frames; one subscribe or
      unsubscribe frame of a stream (a test records them) }
    function DoCanWrite: Boolean; virtual;
    procedure DoSendStream(const aWsSymbol: string; aStream: TsgcTraderStream;
      aInterval: TsgcTraderInterval; aSubscribe: Boolean); virtual;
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
    procedure DoQueryOrder(const aOrder: TsgcTraderOrder); override;
    procedure DoResyncBook(const aSymbol: string); override;
    function DoDropPublic: Boolean; override;
    function DoSequencePolicy(const aSymbol: string)
      : TsgcTraderBookSeqPolicy; override;
    procedure DoSendAmend(const aOrder: TsgcTraderOrder;
      const aNewPrice, aNewQty: TsgcTraderDecimal); override;
    function DoSendCancelAll(const aSymbol: string;
      const aOrders: TArray<TsgcTraderOrder>): Boolean; override;
    procedure DoTick; override;
  public
    constructor Create(const aBrokerId, aProfile: string;
      const aTimeSource: TsgcTraderTimeSource = nil);
    destructor Destroy; override;
    { any thread; the keys never reach a log }
    procedure SetCredentials(const aApiKey, aApiSecret: string);
    function SupportedOrderKinds: TsgcTraderOrderKinds; override;
  end;

implementation

uses
  // sgc
  sgcWebSocket_Client_Base, sgcTrader_Log;

const
  { longest wait of the destructor for a start or stop thread of a client }
  CS_SGCTRADER_KRAKEN_QUIESCE_MS = 30000;
  CS_PATH_TIME = '/0/public/Time';
  CS_PATH_PAIRS = '/0/public/AssetPairs';
  CS_PATH_OHLC = '/0/public/OHLC';
  CS_PATH_TOKEN = '/0/private/GetWebSocketsToken';
  CS_PATH_OPEN_ORDERS = '/0/private/OpenOrders';
  CS_PATH_QUERY_ORDERS = '/0/private/QueryOrders';
  CS_PATH_QUERY_TRADES = '/0/private/QueryTrades';
  CS_PATH_BALANCE = '/0/private/Balance';

type
  TsgcTraderKrakenWS = class(TsgcWS_API_Kraken_V2)
  private
    FToken: string;
    FLastReqId: Integer;
  protected
    { the token of the adapter (REST GetWebSocketsToken on a REST worker)
      instead of the one the component mints on the calling thread }
    procedure DoTradingMethod(const aMethod, aParams: String); override;
  public
    function NextReqId: Integer;
    property NotifyEvents;
    property Token: string read FToken write FToken;
    { req_id of the last trading request }
    property LastReqId: Integer read FLastReqId;
  end;

  { the client of a sink: TsgcTraderWSClient tracks its start and stop
    requests }
  TsgcTraderKrakenClient = class(TsgcTraderWSClient)
  end;

  TsgcTraderKrakenLevels = array [0 .. $FFFFFF] of TsgcTraderBookLevel;
  PsgcTraderKrakenLevels = ^TsgcTraderKrakenLevels;

  { exposes the public GET of the sgcWebSockets client with an exact query;
    aPath is the full path (/0/public/...) }
  TsgcTraderKrakenRestClient = class(TsgcHTTP_API_Kraken_Rest)
  public
    function Send(const aPath, aParams: string): string;
  end;

function TsgcTraderKrakenRestClient.Send(const aPath, aParams: string): string;
begin
  Result := DoHTTP_GET(aPath, aParams);
end;

procedure TsgcTraderKrakenWS.DoTradingMethod(const aMethod, aParams: String);
var
  vParams: string;
begin
  vParams := aParams;
  if vParams <> '' then
    vParams := vParams + ', ';
  vParams := vParams + '"token": "' + FToken + '"';
  FLastReqId := GetNextReqId;
  DoWriteData(DoGetFrame(aMethod, vParams, FLastReqId));
end;

function TsgcTraderKrakenWS.NextReqId: Integer;
begin
  Result := GetNextReqId;
end;

function DoWSInterval(aInterval: TsgcTraderInterval): TsgcWSKrakenInterval;
begin
  case sgcTraderKrakenIntervalMinutes(aInterval) of
    5:
      Result := kin5min;
    15:
      Result := kin15min;
    30:
      Result := kin30min;
    60:
      Result := kin60min;
    240:
      Result := kin240min;
    1440:
      Result := kin1440min;
    10080:
      Result := kin10080min;
  else
    Result := kin1min;
  end;
end;

procedure DoSetupSocket(aClient: TsgcWebSocketClient; aWS: TsgcWS_API_Kraken_V2;
  const aApiKey: string);
begin
  aClient.NotifyEvents := neNoSync;
  aClient.TLSOptions.IOHandler := iohSChannel;
  sgcTraderSetConnectTimeouts(aClient);
  aClient.WatchDog.Interval := CS_SGCTRADER_KRAKEN_RECONNECT_FIRST_S;
  aClient.WatchDog.MaxInterval := CS_SGCTRADER_KRAKEN_RECONNECT_MAX_S;
  aClient.WatchDog.Backoff := wdbExponential;
  aClient.WatchDog.BackoffMultiplier := 2;
  aClient.WatchDog.Jitter := 0;
  aClient.WatchDog.Attempts := 0;
  aClient.WatchDog.Enabled := True;
  // ... the component answers the heartbeat with the application ping
  aClient.HeartBeat.Interval := CS_SGCTRADER_KRAKEN_PING_S;
  aClient.HeartBeat.Enabled := True;
  // ... NotifyEvents is protected in the component: the subclass publishes it
  TsgcTraderKrakenWS(aWS).NotifyEvents := neNoSync;
  aWS.RawMessages := True;
  aWS.Kraken.Resubscribe := False;
  // ... no ApiKey: the public host wss://ws.kraken.com/v2; with the ApiKey
  // ... the private host wss://ws-auth.kraken.com/v2
  aWS.Kraken.Endpoint := kepSpot;
  aWS.Kraken.Beta := False;
  aWS.Kraken.ApiKey := aApiKey;
  aWS.Client := aClient;
end;

{ TsgcTraderBroker_Kraken.TSink }

destructor TsgcTraderBroker_Kraken.TSink.Destroy;
begin
  if FClient <> nil then
  begin
    FClient.WatchDog.Enabled := False;
    // ... a start or stop thread may still be queued or connecting
    TsgcTraderWSClient(FClient).WaitIdle(CS_SGCTRADER_KRAKEN_QUIESCE_MS);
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

function TsgcTraderBroker_Kraken.TSink.DoCurrent: Boolean;
begin
  // ... an aligned Integer read is atomic
  if FPrivate then
    Result := FGeneration = FBroker.FPrivGen
  else
    Result := FGeneration = FBroker.FGen;
end;

function TsgcTraderBroker_Kraken.TSink.DoChannel(aConn: Boolean): string;
begin
  if FPrivate and aConn then
    Result := CS_SGCTRADER_KRAKEN_CH_PRIVATE_CONN
  else if FPrivate then
    Result := CS_SGCTRADER_KRAKEN_CH_PRIVATE
  else if aConn then
    Result := CS_SGCTRADER_KRAKEN_CH_PUBLIC_CONN
  else
    Result := CS_SGCTRADER_KRAKEN_CH_PUBLIC;
end;

procedure TsgcTraderBroker_Kraken.TSink.DoPush(const aChannel, aRaw: string);
begin
  if DoCurrent then
    FBroker.DoSocketPush(aChannel, aRaw, FPrivate);
end;

procedure TsgcTraderBroker_Kraken.TSink.DoStart;
begin
  TsgcTraderWSClient(FClient).Request(True);
end;

procedure TsgcTraderBroker_Kraken.TSink.DoStop;
begin
  TsgcTraderWSClient(FClient).Request(False);
end;

function TsgcTraderBroker_Kraken.TSink.DoStopped: Boolean;
begin
  // ... Active reads the connection pointer of the client, it does not
  // ... touch the socket
  Result := (FClient = nil) or (TsgcTraderWSClient(FClient).Idle and
    not FClient.Active);
end;

procedure TsgcTraderBroker_Kraken.TSink.OnConnect(Connection: TsgcWSConnection);
begin
  if DoCurrent then
    DoPush(DoChannel(True), CS_SGCTRADER_KRAKEN_CONN_UP)
  else
    // ... a start that ran after the stop of a retired client: close it
    DoStop;
end;

procedure TsgcTraderBroker_Kraken.TSink.OnDisconnect
  (Connection: TsgcWSConnection; Code: Integer);
begin
  DoPush(DoChannel(True), CS_SGCTRADER_KRAKEN_CONN_DOWN);
end;

procedure TsgcTraderBroker_Kraken.TSink.OnMessage(Connection: TsgcWSConnection;
  const Text: string);
begin
  DoPush(DoChannel(False), Text);
end;

procedure TsgcTraderBroker_Kraken.TSink.OnError(Connection: TsgcWSConnection;
  const Error: string);
begin
  DoPush(DoChannel(True), CS_SGCTRADER_KRAKEN_CONN_ERROR + Error);
end;

procedure TsgcTraderBroker_Kraken.TSink.OnException
  (Connection: TsgcWSConnection; E: Exception);
begin
  // ... a failed connect arrives here; a graceful close is a disconnect
  DoPush(DoChannel(True), sgcTraderSocketExceptionItem(E,
    CS_SGCTRADER_KRAKEN_CONN_ERROR, CS_SGCTRADER_KRAKEN_CONN_CLOSED));
end;

procedure TsgcTraderBroker_Kraken.TSink.OnBeforeWatchDog(Sender: TObject;
  var Handled: Boolean);
begin
  // ... the WatchDog keeps its timer and attempts; its start goes through
  // ... DoStart so the destructor knows about the thread
  Handled := True;
  if DoCurrent and not FClient.Active then
    DoStart;
end;

{ TsgcTraderBroker_Kraken }

constructor TsgcTraderBroker_Kraken.Create(const aBrokerId, aProfile: string;
  const aTimeSource: TsgcTraderTimeSource);
begin
  inherited Create(aBrokerId, aProfile, aTimeSource);
  SetCapabilities([bcSpot, bcAmend, bcWSOrderEntry],
    CS_SGCTRADER_KRAKEN_CLIENT_ID_LEN);
  RateLimiter.AddBucket(CS_SGCTRADER_KRAKEN_BUCKET_REST,
    CS_SGCTRADER_KRAKEN_REST_PER_WINDOW, CS_SGCTRADER_KRAKEN_REST_WINDOW_MS);
  FStreams := TDictionary<string, TStreamEntry>.Create;
  FMarkets := TDictionary<string, TsgcTraderKrakenMarket>.Create;
  FLastTradeIds := TDictionary<string, Int64>.Create;
  FOhlcLast := TDictionary<string, TsgcTraderCandle>.Create;
  FRetired := TsgcTraderRetiredSinks.Create;
  FBook.Init(2 * CS_SGCTRADER_KRAKEN_BOOK_DEPTH);
  FCredLock := TCriticalSection.Create;
  FReqs := TDictionary<Int64, string>.Create;
  FFillIds := TDictionary<string, Boolean>.Create;
  FFillQty := TDictionary<string, TsgcTraderDecimal>.Create;
  FAltNames := TDictionary<string, string>.Create;
end;

destructor TsgcTraderBroker_Kraken.Destroy;
begin
  inherited;
  // ... Stop (inherited) retires the sink on the engine worker; a broker that
  // ... was never started may still hold one
  DoRetire;
  DoRetirePrivate;
  FRetired.Free;
  FAltNames.Free;
  FFillQty.Free;
  FFillIds.Free;
  FReqs.Free;
  FCredLock.Free;
  FLastTradeIds.Free;
  FOhlcLast.Free;
  FMarkets.Free;
  FStreams.Free;
end;

function TsgcTraderBroker_Kraken.DoWeight: TsgcTraderRateCost;
begin
  Result := TsgcTraderRateCost.Create(CS_SGCTRADER_KRAKEN_BUCKET_REST, 1);
end;

function TsgcTraderBroker_Kraken.DoFetch(aClient: TObject;
  const aKey, aPath, aParams: string): string;
var
  vPath, vParams: string;
begin
  vPath := aPath;
  vParams := aParams;
  Result := FetchRest(aClient, aKey, function(aRestClient: TObject): string
    begin
      try
        Result := TsgcTraderKrakenRestClient(aRestClient).Send(vPath, vParams);
      except
        on E: EsgcHTTPAPIProtocolException do
          raise EsgcTraderBrokerHttp.Create(E.ErrorCode, E.RetryAfterMs,
            E.ErrorMessage);
      end;
    end);
end;

function TsgcTraderBroker_Kraken.DoErrorText(E: Exception): string;
begin
  if E is EsgcTraderBrokerHttp then
    Result := 'HTTP ' + IntToStr(EsgcTraderBrokerHttp(E).Status) + ' ' +
      Copy(EsgcTraderBrokerHttp(E).Body, 1, 200)
  else
    Result := E.Message;
end;

function TsgcTraderBroker_Kraken.DoRestError(const aWhat, aSymbol: string)
  : TsgcTraderRestError;
var
  vWhat, vSymbol: string;
begin
  vWhat := aWhat;
  vSymbol := aSymbol;
  Result := procedure(E: Exception)
    begin
      ReportMessage(bekError, vSymbol, vWhat + ': ' + DoErrorText(E));
    end;
end;

function TsgcTraderBroker_Kraken.DoStreamKey(aStream: TsgcTraderStream;
const aWsSymbol: string; aInterval: TsgcTraderInterval): string;
begin
  Result := IntToStr(Ord(aStream)) + '|' + aWsSymbol;
  if aStream = stCandles then
    Result := Result + '|' +
      IntToStr(sgcTraderKrakenIntervalMinutes(aInterval));
end;

function TsgcTraderBroker_Kraken.DoCreateSink(aPrivate: Boolean): TSink;
var
  vClient: TsgcTraderKrakenClient;
  vWS: TsgcTraderKrakenWS;
begin
  Result := TSink.Create;
  try
    Result.FBroker := Self;
    Result.FPrivate := aPrivate;
    // ... from here on the events of the earlier sinks are stale
    if aPrivate then
      Result.FGeneration := TInterlocked.Increment(FPrivGen)
    else
      Result.FGeneration := TInterlocked.Increment(FGen);
    vClient := TsgcTraderKrakenClient.Create(nil);
    Result.FClient := vClient;
    vWS := TsgcTraderKrakenWS.Create(nil);
    Result.FWS := vWS;
    vClient.OnConnect := Result.OnConnect;
    vClient.OnDisconnect := Result.OnDisconnect;
    vClient.OnMessage := Result.OnMessage;
    vClient.OnError := Result.OnError;
    vClient.OnException := Result.OnException;
    vClient.OnBeforeWatchDog := Result.OnBeforeWatchDog;
    if aPrivate then
    begin
      FCredLock.Enter;
      try
        DoSetupSocket(vClient, vWS, FApiKey);
      finally
        FCredLock.Leave;
      end;
    end
    else
      DoSetupSocket(vClient, vWS, '');
  except
    Result.Free;
    raise;
  end;
end;

procedure TsgcTraderBroker_Kraken.DoRetire;
var
  vSink: TSink;
begin
  vSink := FSink;
  if vSink = nil then
    Exit;
  FSink := nil;
  // ... every later event of it is stale
  TInterlocked.Increment(FGen);
  vSink.FClient.WatchDog.Enabled := False;
  // ... returns at once, a thread of the component disconnects
  vSink.DoStop;
  FRetired.Add(vSink, vSink.DoStopped);
end;

procedure TsgcTraderBroker_Kraken.DoRetirePrivate;
var
  vSink: TSink;
begin
  vSink := FPriv;
  if vSink = nil then
    Exit;
  FPriv := nil;
  TInterlocked.Increment(FPrivGen);
  vSink.FClient.WatchDog.Enabled := False;
  vSink.DoStop;
  FRetired.Add(vSink, vSink.DoStopped);
end;

procedure TsgcTraderBroker_Kraken.DoSocketPush(const aChannel, aRaw: string;
aPrivate: Boolean);
begin
  // ... a private item is recorded with the private mark
  PushInbound(aChannel, Clock.LocalNow, aRaw, aPrivate);
end;

function TsgcTraderBroker_Kraken.DoCanWrite: Boolean;
begin
  Result := FUp and (FSink <> nil);
end;

procedure TsgcTraderBroker_Kraken.DoSendStream(const aWsSymbol: string;
aStream: TsgcTraderStream; aInterval: TsgcTraderInterval; aSubscribe: Boolean);
var
  vWS: TsgcWS_API_Kraken_V2;
begin
  vWS := FSink.FWS;
  case aStream of
    stBook:
      if aSubscribe then
        vWS.SubscribeBook([aWsSymbol], kde100)
      else
        vWS.UnSubscribeBook([aWsSymbol], kde100);
    stTrades:
      if aSubscribe then
        vWS.SubscribeTrade([aWsSymbol])
      else
        vWS.UnSubscribeTrade([aWsSymbol]);
    stTicker:
      if aSubscribe then
        vWS.SubscribeTicker([aWsSymbol])
      else
        vWS.UnSubscribeTicker([aWsSymbol]);
    stCandles:
      if aSubscribe then
        vWS.SubscribeOHLC([aWsSymbol], DoWSInterval(aInterval))
      else
        vWS.UnSubscribeOHLC([aWsSymbol], DoWSInterval(aInterval));
  end;
end;

procedure TsgcTraderBroker_Kraken.DoSendAll;
var
  vKeys: TArray<string>;
  vEntry: TStreamEntry;
  i: Integer;
begin
  if not DoCanWrite then
    Exit;
  vKeys := FStreams.Keys.ToArray;
  for i := 0 to High(vKeys) do
  begin
    vEntry := FStreams[vKeys[i]];
    if vEntry.Sent then
      Continue;
    // ... an interval built from the streamed one has no subscribe
    if (vEntry.Stream = stCandles) and
      (DoLiveCandleKey(vEntry.WsSymbol) <> vKeys[i]) then
      Continue;
    DoSendStream(vEntry.WsSymbol, vEntry.Stream, vEntry.Interval, True);
    vEntry.Sent := True;
    FStreams[vKeys[i]] := vEntry;
  end;
end;

procedure TsgcTraderBroker_Kraken.DoMarkUnsent;
var
  vKeys: TArray<string>;
  vEntry: TStreamEntry;
  i: Integer;
begin
  FOhlcLast.Clear;
  vKeys := FStreams.Keys.ToArray;
  for i := 0 to High(vKeys) do
  begin
    vEntry := FStreams[vKeys[i]];
    vEntry.Sent := False;
    FStreams[vKeys[i]] := vEntry;
  end;
end;

procedure TsgcTraderBroker_Kraken.DoConnectPublic;
begin
  if FSink = nil then
    FSink := DoCreateSink(False);
  // ... returns at once: every outcome comes back as a conn item
  FSink.DoStart;
end;

procedure TsgcTraderBroker_Kraken.DoConnectPrivate;
begin
  // ... a replay pushes the private conn items itself
  if Offline then
    Exit;
  if FPriv = nil then
    FPriv := DoCreateSink(True);
  // ... returns at once: every outcome comes back as a conn item
  FPriv.DoStart;
end;

procedure TsgcTraderBroker_Kraken.DoDisconnect;
begin
  DoRetire;
  DoRetirePrivate;
  FPrivUp := False;
  FPrivReady := False;
  FPendingAcks := 0;
  FToken := '';
  FTokenMs := 0;
  FReqs.Clear;
  FUp := False;
  // ... a new connection holds nothing: every stream is sent again
  DoMarkUnsent;
end;

procedure TsgcTraderBroker_Kraken.DoSubscribe(const aSymbol: string;
aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vInstrument: TsgcTraderInstrument;
  vStream: TsgcTraderStream;
  vEntry: TStreamEntry;
  vKey, vLive: string;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) or
    not FMarkets.ContainsKey(vInstrument.NativeSymbol) then
    raise EsgcTraderBroker.Create('unknown instrument ' + aSymbol);
  if (stCandles in aStreams) and (sgcTraderKrakenIntervalMinutes(aInterval) = 0)
  then
    raise EsgcTraderBroker.Create('Kraken has no candles of this interval');
  for vStream := Low(TsgcTraderStream) to High(TsgcTraderStream) do
  begin
    if not(vStream in aStreams) then
      Continue;
    vKey := DoStreamKey(vStream, vInstrument.NativeSymbol, aInterval);
    if FStreams.ContainsKey(vKey) then
      Continue;
    vEntry.Symbol := aSymbol;
    vEntry.WsSymbol := vInstrument.NativeSymbol;
    vEntry.Stream := vStream;
    vEntry.Interval := aInterval;
    vEntry.Sent := False;
    if vStream = stCandles then
    begin
      vLive := DoLiveCandleKey(vEntry.WsSymbol);
      FStreams.Add(vKey, vEntry);
      DoUpdateLiveCandles(vEntry.WsSymbol, vLive);
      Continue;
    end;
    // ... a book subscribe brings its own snapshot
    if DoCanWrite then
    begin
      DoSendStream(vEntry.WsSymbol, vEntry.Stream, vEntry.Interval, True);
      vEntry.Sent := True;
    end;
    FStreams.Add(vKey, vEntry);
  end;
end;

procedure TsgcTraderBroker_Kraken.DoUnsubscribe(const aSymbol: string;
aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vInstrument: TsgcTraderInstrument;
  vStream: TsgcTraderStream;
  vEntry: TStreamEntry;
  vKey, vLive: string;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) then
    Exit;
  for vStream := Low(TsgcTraderStream) to High(TsgcTraderStream) do
  begin
    if not(vStream in aStreams) then
      Continue;
    vKey := DoStreamKey(vStream, vInstrument.NativeSymbol, aInterval);
    if not FStreams.TryGetValue(vKey, vEntry) then
      Continue;
    vLive := DoLiveCandleKey(vEntry.WsSymbol);
    FStreams.Remove(vKey);
    if vStream = stTrades then
      FLastTradeIds.Remove(vInstrument.NativeSymbol);
    if vEntry.Sent and DoCanWrite then
      DoSendStream(vEntry.WsSymbol, vEntry.Stream, vEntry.Interval, False);
    // ... the next interval in use takes the ohlc stream of the symbol
    if vStream = stCandles then
      DoUpdateLiveCandles(vEntry.WsSymbol, vLive);
  end;
end;

function TsgcTraderBroker_Kraken.DoLiveCandleKey(const aWsSymbol
  : string): string;
var
  vPair: TPair<string, TStreamEntry>;
  vBest, vMinutes: Integer;
begin
  Result := '';
  vBest := MaxInt;
  for vPair in FStreams do
    if (vPair.Value.Stream = stCandles) and (vPair.Value.WsSymbol = aWsSymbol)
    then
    begin
      vMinutes := sgcTraderKrakenIntervalMinutes(vPair.Value.Interval);
      if vMinutes < vBest then
      begin
        vBest := vMinutes;
        Result := vPair.Key;
      end;
    end;
end;

procedure TsgcTraderBroker_Kraken.DoUpdateLiveCandles(const aWsSymbol,
  aOldKey: string);
var
  vKey: string;
  vEntry: TStreamEntry;
  vPair: TPair<string, TStreamEntry>;
  vMinutes, vOther: Integer;
begin
  vKey := DoLiveCandleKey(aWsSymbol);
  if vKey <> aOldKey then
  begin
    // ... a smaller interval takes the stream: the venue refuses a second
    // ... ohlc interval on a symbol, the one before is built from it now
    if FStreams.TryGetValue(aOldKey, vEntry) then
    begin
      if vEntry.Sent and DoCanWrite then
        DoSendStream(vEntry.WsSymbol, vEntry.Stream, vEntry.Interval, False);
      vEntry.Sent := False;
      FStreams[aOldKey] := vEntry;
    end;
    FOhlcLast.Remove(aWsSymbol);
  end;
  if (vKey = '') or not FStreams.TryGetValue(vKey, vEntry) then
    Exit;
  if not vEntry.Sent and DoCanWrite then
  begin
    DoSendStream(vEntry.WsSymbol, vEntry.Stream, vEntry.Interval, True);
    vEntry.Sent := True;
    FStreams[vKey] := vEntry;
  end;
  // ... an interval that is no multiple of the streamed one cannot be built
  // ... from it: its chart gets history only, and says so
  vMinutes := sgcTraderKrakenIntervalMinutes(vEntry.Interval);
  for vPair in FStreams do
    if (vPair.Value.Stream = stCandles) and (vPair.Value.WsSymbol = aWsSymbol)
    then
    begin
      vOther := sgcTraderKrakenIntervalMinutes(vPair.Value.Interval);
      if vOther mod vMinutes <> 0 then
        ReportMessage(bekInfo, vPair.Value.Symbol,
          Format('Kraken streams one candle interval per symbol: the %d ' +
          'min candles get no live updates next to the %d min ones',
          [vOther, vMinutes]));
    end;
end;

procedure TsgcTraderBroker_Kraken.DoFoldCandles(const aSymbol,
  aWsSymbol: string; aInterval: TsgcTraderInterval;
const aCandles: TArray<TsgcTraderCandle>; aSnapshot: Boolean);
var
  vPair: TPair<string, TStreamEntry>;
  vTargets: TArray<TsgcTraderInterval>;
  vSeries: TsgcTraderCandleSeries;
  vPrev, vLast, vNew: TsgcTraderCandle;
  vHasPrev, vHasLast: Boolean;
  vLive, vMinutes, i, j: Integer;
  vDelta: Double;
  vMs, vBucket: Int64;
begin
  // ... only the streamed interval builds the others; a late message of
  // ... the interval it replaced reaches its own series only
  if DoLiveCandleKey(aWsSymbol) <> DoStreamKey(stCandles, aWsSymbol, aInterval)
  then
    Exit;
  vLive := sgcTraderKrakenIntervalMinutes(aInterval);
  vTargets := nil;
  for vPair in FStreams do
    if (vPair.Value.Stream = stCandles) and (vPair.Value.WsSymbol = aWsSymbol)
    then
    begin
      vMinutes := sgcTraderKrakenIntervalMinutes(vPair.Value.Interval);
      if (vMinutes > vLive) and (vMinutes mod vLive = 0) then
        vTargets := vTargets + [vPair.Value.Interval];
    end;
  for i := 0 to High(aCandles) do
  begin
    vHasPrev := FOhlcLast.TryGetValue(aWsSymbol, vPrev);
    if vHasPrev and (aCandles[i].OpenTime < vPrev.OpenTime) then
      Continue;
    // ... the volume grows by what the live candle added since its message
    // ... before; a snapshot and the first message of a connection repeat
    // ... what the history holds already
    if aSnapshot or not vHasPrev then
      vDelta := 0
    else if aCandles[i].OpenTime = vPrev.OpenTime then
      vDelta := aCandles[i].Volume - vPrev.Volume
    else
      vDelta := aCandles[i].Volume;
    if vDelta < 0 then
      vDelta := 0;
    FOhlcLast.AddOrSetValue(aWsSymbol, aCandles[i]);
    for j := 0 to High(vTargets) do
    begin
      vMs := sgcTraderIntervalMs(vTargets[j]);
      vBucket := aCandles[i].OpenTime - aCandles[i].OpenTime mod vMs;
      vSeries := Candles(aSymbol, vTargets[j]);
      vHasLast := (vSeries <> nil) and vSeries.LastCandle(vLast);
      if vHasLast and (vLast.OpenTime > vBucket) then
        Continue;
      if vHasLast and (vLast.OpenTime = vBucket) then
      begin
        vNew := vLast;
        if aCandles[i].High > vNew.High then
          vNew.High := aCandles[i].High;
        if aCandles[i].Low < vNew.Low then
          vNew.Low := aCandles[i].Low;
        vNew.Close := aCandles[i].Close;
        vNew.Volume := vNew.Volume + vDelta;
      end
      else
      begin
        // ... a new bar closes the one before it
        if vHasLast and not vLast.Closed then
        begin
          vLast.Closed := True;
          ApplyCandle(aSymbol, vTargets[j], vLast);
        end;
        vNew := aCandles[i];
        vNew.OpenTime := vBucket;
        vNew.Closed := False;
      end;
      ApplyCandle(aSymbol, vTargets[j], vNew);
    end;
  end;
end;

procedure TsgcTraderBroker_Kraken.DoResyncBook(const aSymbol: string);
var
  vInstrument: TsgcTraderInstrument;
  vEntry: TStreamEntry;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) then
  begin
    ReportMessage(bekError, aSymbol, 'Book snapshot: unknown instrument');
    Exit;
  end;
  // ... a stream not sent yet brings its snapshot with its first subscribe
  if not FStreams.TryGetValue(DoStreamKey(stBook, vInstrument.NativeSymbol,
    ti1m), vEntry) or not vEntry.Sent or not DoCanWrite then
    Exit;
  // ... the venue sends a new snapshot after a new subscribe
  DoSendStream(vEntry.WsSymbol, vEntry.Stream, vEntry.Interval, False);
  DoSendStream(vEntry.WsSymbol, vEntry.Stream, vEntry.Interval, True);
end;

function TsgcTraderBroker_Kraken.DoSequencePolicy(const aSymbol: string)
  : TsgcTraderBookSeqPolicy;
begin
  Result := bspKrakenV2;
end;

procedure TsgcTraderBroker_Kraken.DoHandleTrades(const aRaw: string;
const aMarket: TsgcTraderKrakenMarket);
var
  vTrades: TArray<TsgcTraderTrade>;
  vLast, vId: Int64;
  i: Integer;
begin
  if not sgcTraderKrakenParseTrades(aRaw, aMarket, vTrades) then
  begin
    ReportMessage(bekError, aMarket.Symbol, 'Kraken: malformed trade ' +
      Copy(aRaw, 1, 200));
    Exit;
  end;
  if not FLastTradeIds.TryGetValue(aMarket.Symbol, vLast) then
    vLast := 0;
  for i := 0 to High(vTrades) do
  begin
    vId := StrToInt64Def(vTrades[i].TradeId, 0);
    // ... the snapshot of a new subscribe repeats the latest trades
    if (vId > 0) and (vId <= vLast) then
      Continue;
    if vId > vLast then
      vLast := vId;
    ApplyTrade(vTrades[i]);
  end;
  FLastTradeIds.AddOrSetValue(aMarket.Symbol, vLast);
  if Length(vTrades) > 0 then
    NotifyPublicMessage(vTrades[High(vTrades)].Time);
end;

procedure TsgcTraderBroker_Kraken.DoHandlePublic(const aRaw: string);
var
  vRoute: TsgcTraderKrakenRoute;
  vMarket: TsgcTraderKrakenMarket;
  vTicker: TsgcTraderTicker;
  vCandles: TArray<TsgcTraderCandle>;
  vInterval: TsgcTraderInterval;
  i: Integer;
begin
  if not sgcTraderKrakenRoute(aRaw, vRoute) then
  begin
    ReportMessage(bekError, '', 'Kraken: malformed message ' +
      Copy(aRaw, 1, 200));
    Exit;
  end;
  if vRoute.Method <> '' then
  begin
    // ... acks of subscribe and unsubscribe; pong carries no success
    if (vRoute.Method <> 'pong') and not vRoute.Success then
      ReportMessage(bekError, vRoute.Symbol, 'Kraken refused ' + vRoute.Method +
        ': ' + vRoute.Error);
    Exit;
  end;
  case vRoute.Channel of
    kchHeartbeat, kchStatus:
      NotifyPublicMessage(0);
    kchBook, kchTrade, kchTicker, kchOHLC:
      begin
        if not FMarkets.TryGetValue(vRoute.Symbol, vMarket) then
          Exit;
        case vRoute.Channel of
          kchBook:
            if sgcTraderKrakenParseBook(aRaw, vMarket, FBook) then
            begin
              NotifyPublicMessage(FBook.Time);
              ApplyBookDelta(vMarket.Symbol,
                Slice(PsgcTraderKrakenLevels(FBook.Bids)^, FBook.BidCount),
                Slice(PsgcTraderKrakenLevels(FBook.Asks)^, FBook.AskCount),
                FBook.SeqInfo(vMarket, CS_SGCTRADER_KRAKEN_BOOK_DEPTH));
            end
            else
              ReportMessage(bekError, vMarket.Symbol, 'Kraken: malformed book '
                + Copy(aRaw, 1, 200));
          kchTrade:
            DoHandleTrades(aRaw, vMarket);
          kchTicker:
            begin
              if not TryGetTicker(vMarket.Symbol, vTicker) then
                vTicker := Default (TsgcTraderTicker);
              if sgcTraderKrakenParseTicker(aRaw, vMarket, vTicker) then
              begin
                NotifyPublicMessage(vTicker.Time);
                ApplyTicker(vTicker);
              end;
            end;
          kchOHLC:
            if sgcTraderKrakenParseCandles(aRaw, vMarket, vInterval, vCandles)
            then
            begin
              NotifyPublicMessage(0);
              for i := 0 to High(vCandles) do
                ApplyCandle(vMarket.Symbol, vInterval, vCandles[i]);
              DoFoldCandles(vMarket.Symbol, vRoute.Symbol, vInterval, vCandles,
                vRoute.IsSnapshot);
            end;
        end;
      end;
  end;
end;

procedure TsgcTraderBroker_Kraken.DoHandleConn(const aRaw: string);
begin
  if aRaw = CS_SGCTRADER_KRAKEN_CONN_UP then
  begin
    if not FUp then
    begin
      FUp := True;
      NotifyPublicConnected;
      DoSendAll;
    end;
  end
  else if aRaw = CS_SGCTRADER_KRAKEN_CONN_DOWN then
  begin
    // ... a new connection holds nothing: its streams are sent again
    DoMarkUnsent;
    if FUp then
    begin
      FUp := False;
      NotifyPublicDisconnected;
    end;
  end
  else if StartsStr(CS_SGCTRADER_KRAKEN_CONN_CLOSED, aRaw) then
    sgcTraderLog.Info('Kraken', 'the venue closed the connection, ' + Copy(aRaw,
      Length(CS_SGCTRADER_KRAKEN_CONN_CLOSED) + 1, MaxInt))
  else if StartsStr(CS_SGCTRADER_KRAKEN_CONN_ERROR, aRaw) then
    ReportMessage(bekError, '', 'Kraken: ' + Copy(aRaw,
      Length(CS_SGCTRADER_KRAKEN_CONN_ERROR) + 1, MaxInt));
end;

procedure TsgcTraderBroker_Kraken.DoHandleMessage(const aChannel, aRaw: string;
aRecvMs: Int64);
begin
  if aChannel = CS_SGCTRADER_KRAKEN_CH_PUBLIC then
    DoHandlePublic(aRaw)
  else if aChannel = CS_SGCTRADER_KRAKEN_CH_PUBLIC_CONN then
    DoHandleConn(aRaw)
  else if aChannel = CS_SGCTRADER_KRAKEN_CH_PRIVATE then
    DoHandlePrivate(aRaw)
  else if aChannel = CS_SGCTRADER_KRAKEN_CH_PRIVATE_CONN then
    DoHandlePrivateConn(aRaw);
end;

function TsgcTraderBroker_Kraken.DoCreateRestClient: TObject;
var
  vClient: TsgcTraderKrakenRestClient;
begin
  vClient := TsgcTraderKrakenRestClient.Create(nil);
  try
    // SChannel as the WebSocket client: the app ships no OpenSSL libraries
    vClient.TLSOptions.IOHandler := iohSChannel;
    sgcTraderSetRestTimeouts(vClient);
  except
    vClient.Free;
    raise;
  end;
  Result := vClient;
end;

procedure TsgcTraderBroker_Kraken.DoApplyPairs(const aPairs
  : TsgcTraderKrakenPairs);
var
  vList: TArray<TsgcTraderInstrument>;
  vMarket: TsgcTraderKrakenMarket;
  i: Integer;
begin
  FMarkets.Clear;
  FAltNames.Clear;
  vList := nil;
  for i := 0 to High(aPairs.Pairs) do
    if vMarket.Init(aPairs.Pairs[i].Instrument.NativeSymbol,
      aPairs.Pairs[i].AltName, aPairs.Pairs[i].Instrument.PriceTick,
      aPairs.Pairs[i].Instrument.LotStep, aPairs.Pairs[i].PricePrecision,
      aPairs.Pairs[i].QtyPrecision) then
    begin
      FMarkets.AddOrSetValue(vMarket.Symbol, vMarket);
      FAltNames.AddOrSetValue(vMarket.AltName, vMarket.Symbol);
      vList := vList + [aPairs.Pairs[i].Instrument];
    end;
  if aPairs.Skipped > 0 then
    sgcTraderLog.Info('Kraken', IntToStr(aPairs.Skipped) +
      ' asset pairs skipped (no v2 symbol, dark pool or not a currency)');
  ApplyInstruments(vList);
end;

procedure TsgcTraderBroker_Kraken.DoLoadInstruments;
begin
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight, DoWeight],
    procedure(aClient: TObject)
    var
      vSend, vRecv, vServer: Int64;
      vPairs: TsgcTraderKrakenPairs;
    begin
      vSend := Clock.LocalNow;
      vServer := sgcTraderKrakenParseServerTime(DoFetch(aClient,
        'GET ' + CS_PATH_TIME, CS_PATH_TIME, ''));
      vRecv := Clock.LocalNow;
      // ... whole seconds: the middle of the second is the best estimate
      NotifyServerTime(vSend, vServer + 500, vRecv);
      vPairs := sgcTraderKrakenParseAssetPairs(DoFetch(aClient,
        'GET ' + CS_PATH_PAIRS, CS_PATH_PAIRS, ''), BrokerId);
      PostCommand(procedure
        begin
          DoApplyPairs(vPairs);
        end);
    end, DoRestError('Load instruments', '')));
end;

procedure TsgcTraderBroker_Kraken.DoRequestCandles(const aSymbol: string;
aInterval: TsgcTraderInterval; aEndTime: Int64; aCount: Integer);
var
  vInstrument: TsgcTraderInstrument;
  vMarket: TsgcTraderKrakenMarket;
  vSymbol, vParams: string;
  vMinutes: Integer;
begin
  if aCount <= 0 then
    Exit;
  vMinutes := sgcTraderKrakenIntervalMinutes(aInterval);
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) or
    not FMarkets.TryGetValue(vInstrument.NativeSymbol, vMarket) or (vMinutes = 0)
  then
  begin
    ReportMessage(bekError, aSymbol, 'Candles: unknown instrument or interval');
    Exit;
  end;
  vSymbol := aSymbol;
  vParams := 'pair=' + vMarket.AltName + '&interval=' + IntToStr(vMinutes);
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vAll, vCandles: TArray<TsgcTraderCandle>;
      vLast: Int64;
      i: Integer;
    begin
      vAll := sgcTraderKrakenParseOHLC(DoFetch(aClient, 'GET ' + CS_PATH_OHLC +
        '?' + vParams, CS_PATH_OHLC, vParams), vLast);
      // ... paging back: the bars at or before aEndTime of the 720 kept
      vCandles := nil;
      for i := 0 to High(vAll) do
        if (aEndTime <= 0) or (vAll[i].OpenTime <= aEndTime) then
          vCandles := vCandles + [vAll[i]];
      if Length(vCandles) > aCount then
        vCandles := Copy(vCandles, Length(vCandles) - aCount, aCount);
      if Length(vCandles) = 0 then
      begin
        ReportMessage(bekInfo, vSymbol, CS_SGCTRADER_KRAKEN_NO_HISTORY);
        Exit;
      end;
      PostCommand(procedure
        begin
          ApplyCandleHistory(vSymbol, aInterval, vCandles);
        end);
    end, DoRestError('Candles', aSymbol)));
end;

{ --- private half --- }

procedure TsgcTraderBroker_Kraken.SetCredentials(const aApiKey,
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

function TsgcTraderBroker_Kraken.SupportedOrderKinds: TsgcTraderOrderKinds;
begin
  // ... limit (gtc, ioc, fok), post only limit and market
  Result := [tokMarket, tokLimit, tokLimitMaker];
end;

function TsgcTraderBroker_Kraken.DoFetchPrivate(aClient: TObject;
const aKey: string; const aCall: TFunc<TsgcHTTP_API_Kraken_Rest,
  string>): string;
var
  vCall: TFunc<TsgcHTTP_API_Kraken_Rest, string>;
  vError: string;
begin
  vCall := aCall;
  Result := FetchRest(aClient, aKey, function(aRestClient: TObject): string
    var
      vApi: TsgcHTTP_API_Kraken_Rest;
    begin
      vApi := TsgcHTTP_API_Kraken_Rest(aRestClient);
      FCredLock.Enter;
      try
        vApi.KrakenOptions.ApiKey := FApiKey;
        vApi.KrakenOptions.ApiSecret := FApiSecret;
      finally
        FCredLock.Leave;
      end;
      try
        Result := vCall(vApi);
      except
        on E: EsgcHTTPAPIProtocolException do
          raise EsgcTraderBrokerHttp.Create(E.ErrorCode, E.RetryAfterMs,
            E.ErrorMessage);
      end;
    end);
  // ... a refusal is HTTP 200 with a non empty error array
  vError := sgcTraderKrakenRestError(Result);
  if vError <> '' then
  begin
    if (Pos('Rate limit', vError) > 0) or (Pos('Throttled', vError) > 0) then
      PenalizeHttp(429, 0);
    raise EsgcTraderKrakenVenue.Create(vError);
  end;
end;

procedure TsgcTraderBroker_Kraken.DoRequestToken(aSubscribe: Boolean);
var
  vConn: Integer;
  vSubscribe: Boolean;
begin
  if FTokenBusy then
    Exit;
  FTokenBusy := True;
  vConn := FPrivConn;
  vSubscribe := aSubscribe;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vToken: string;
      vExpires: Integer;
    begin
      vToken := sgcTraderKrakenParseToken(DoFetchPrivate(aClient,
        'POST ' + CS_PATH_TOKEN,
        function(aApi: TsgcHTTP_API_Kraken_Rest): string
        begin
          Result := aApi.GetWebSocketsToken;
        end), vExpires);
      PostCommand(procedure
        begin
          FTokenBusy := False;
          // ... the token of an earlier connection is not used
          if (vConn <> FPrivConn) or not FPrivUp then
            Exit;
          FToken := vToken;
          FTokenMs := Clock.LocalNow;
          if vSubscribe then
            DoSubscribePrivate;
        end);
    end, procedure(E: Exception)
    var
      vReason: string;
      vVenue: Boolean;
    begin
      vReason := DoErrorText(E);
      vVenue := E is EsgcTraderKrakenVenue;
      PostCommand(procedure
        begin
          FTokenBusy := False;
          if vVenue then
            NotifyAuthFailed('Kraken refused the key (GetWebSocketsToken): '
              + vReason)
          else
            ReportMessage(bekError, '', 'Kraken GetWebSocketsToken: ' +
              vReason);
        end);
    end));
end;

procedure TsgcTraderBroker_Kraken.DoSubscribePrivate;
var
  vWS: TsgcTraderKrakenWS;
begin
  // ... the component keeps no subscriptions (Resubscribe False): every
  // ... connection subscribes again, with its own token
  if Offline or (FPriv = nil) then
    Exit;
  vWS := TsgcTraderKrakenWS(FPriv.FWS);
  vWS.Token := FToken;
  try
    FPriv.FClient.WriteData(sgcTraderKrakenPrivateSubscribe('executions',
      FToken, vWS.NextReqId));
    FPriv.FClient.WriteData(sgcTraderKrakenPrivateSubscribe('balances', FToken,
      vWS.NextReqId));
  except
    on E: Exception do
      ReportMessage(bekError, '', 'Kraken private subscribe: ' + E.Message);
  end;
end;

procedure TsgcTraderBroker_Kraken.DoTick;
begin
  inherited;
  // ... a stopped sink is freed once its stop has completed
  FRetired.Sweep(Clock.LocalNow);
  // ... a token is accepted within 15 minutes of its creation: a new one
  // ... before that
  if FPrivReady and (FToken <> '') and not FTokenBusy and
    sgcTraderKrakenTokenDue(FTokenMs, Clock.LocalNow) then
    DoRequestToken(False);
end;

function TsgcTraderBroker_Kraken.DoCanTrade: Boolean;
begin
  Result := FPrivReady and (FPriv <> nil) and (FToken <> '');
end;

function TsgcTraderBroker_Kraken.DoTradingWS: TsgcWS_API_Kraken_V2;
begin
  Result := FPriv.FWS;
  TsgcTraderKrakenWS(Result).Token := FToken;
end;

procedure TsgcTraderBroker_Kraken.DoTrack(const aKind: string;
const aIds: array of string);
var
  vText: string;
  i: Integer;
begin
  vText := aKind + '|';
  for i := 0 to High(aIds) do
  begin
    if i > 0 then
      vText := vText + ',';
    vText := vText + aIds[i];
  end;
  FReqs.AddOrSetValue(TsgcTraderKrakenWS(FPriv.FWS).LastReqId, vText);
end;

function TsgcTraderBroker_Kraken.DoClientIdOf(const aExec
  : TsgcTraderKrakenExec): string;
var
  vOrder: TsgcTraderOrder;
begin
  if aExec.ClOrdId <> '' then
    Exit(aExec.ClOrdId);
  if (aExec.OrderId <> '') and Orders.TryGetByExchangeId(aExec.OrderId, vOrder)
  then
    Exit(vOrder.ClientOrderId);
  // ... an order placed without cl_ord_id (outside sgcTrader): its order id
  Result := aExec.OrderId;
end;

function TsgcTraderBroker_Kraken.DoMapRest(const aExec: TsgcTraderKrakenExec;
out aOrder: TsgcTraderOrder): Boolean;
var
  vSymbol, vCid: string;
  vFill: TsgcTraderFill;
begin
  Result := FAltNames.TryGetValue(aExec.Pair, vSymbol);
  if not Result then
    Exit;
  vCid := DoClientIdOf(aExec);
  // ... the store copy keeps what REST does not carry (time in force)
  if not Orders.TryGetByClientId(vCid, aOrder) then
  begin
    aOrder := Default (TsgcTraderOrder);
    aOrder.ClientOrderId := vCid;
  end;
  aOrder.Symbol := vSymbol;
  sgcTraderKrakenMergeExec(aExec, aOrder, vFill);
end;

procedure TsgcTraderBroker_Kraken.DoHandlePrivateConn(const aRaw: string);
begin
  if aRaw = CS_SGCTRADER_KRAKEN_CONN_UP then
  begin
    FPrivUp := True;
    FPrivReady := False;
    Inc(FPrivConn);
    // ... one ack per channel
    FPendingAcks := 2;
    FExecSeq := 0;
    // ... a new token for every connection
    FToken := '';
    FTokenMs := 0;
    FTokenBusy := False;
    NotifyPrivateConnected;
    DoRequestToken(True);
  end
  else if aRaw = CS_SGCTRADER_KRAKEN_CONN_DOWN then
  begin
    if not FPrivUp then
      Exit;
    FPrivUp := False;
    FPrivReady := False;
    FPendingAcks := 0;
    FToken := '';
    FTokenMs := 0;
    // ... the answers of the requests in flight never come: the order
    // ... timeout queries those orders by client order id
    FReqs.Clear;
    NotifyPrivateDisconnected;
    ReportMessage(bekInfo, '', 'Kraken private stream down');
  end
  else if StartsStr(CS_SGCTRADER_KRAKEN_CONN_CLOSED, aRaw) then
    sgcTraderLog.Info('Kraken', 'the venue closed the private connection, ' +
      Copy(aRaw, Length(CS_SGCTRADER_KRAKEN_CONN_CLOSED) + 1, MaxInt))
  else if StartsStr(CS_SGCTRADER_KRAKEN_CONN_ERROR, aRaw) then
    ReportMessage(bekError, '', 'Kraken private: ' + Copy(aRaw,
      Length(CS_SGCTRADER_KRAKEN_CONN_ERROR) + 1, MaxInt));
end;

procedure TsgcTraderBroker_Kraken.DoHandlePrivate(const aRaw: string);
var
  vAnswer: TsgcTraderKrakenAnswer;
begin
  case sgcTraderKrakenPrivateKind(aRaw) of
    kpkExecutions:
      DoHandleExecutions(aRaw);
    kpkBalances:
      DoHandleBalances(aRaw);
    kpkAnswer:
      if sgcTraderKrakenParseAnswer(aRaw, vAnswer) then
        DoHandleAnswer(vAnswer);
    kpkNone:
      ReportMessage(bekError, '', 'Kraken private: malformed message');
  end;
end;

procedure TsgcTraderBroker_Kraken.DoHandleAnswer(const aAnswer
  : TsgcTraderKrakenAnswer);
var
  vTrack, vId: string;
  vIds: TArray<string>;
  i: Integer;
begin
  if aAnswer.Method = 'subscribe' then
  begin
    if not aAnswer.Success then
    begin
      // ... the token or the permissions of the key were refused
      NotifyAuthFailed('Kraken refused the private subscribe: ' +
        aAnswer.Error);
      Exit;
    end;
    if (aAnswer.Channel <> 'executions') and (aAnswer.Channel <> 'balances')
    then
      Exit;
    if FPendingAcks > 0 then
      Dec(FPendingAcks);
    if (FPendingAcks = 0) and FPrivUp and not FPrivReady then
    begin
      // ... both channels confirmed: the base reconciles before trading
      FPrivReady := True;
      NotifyAuthenticated;
      NotifyPrivateReady;
    end;
    Exit;
  end;
  vTrack := '';
  if FReqs.TryGetValue(aAnswer.ReqId, vTrack) then
    FReqs.Remove(aAnswer.ReqId);
  vIds := nil;
  if Length(vTrack) > 2 then
    vIds := Copy(vTrack, 3, MaxInt).Split([',']);
  vId := aAnswer.ClOrdId;
  if (vId = '') and (Length(vIds) > 0) then
    vId := vIds[0];
  if aAnswer.Method = 'add_order' then
  begin
    if vId = '' then
      Exit;
    if aAnswer.Success then
      ApplyOrderAck(vId, aAnswer.OrderId, Clock.ServerNow)
    else
      ApplyOrderReject(vId, aAnswer.Error);
  end
  else if aAnswer.Method = 'amend_order' then
  begin
    if aAnswer.Success then
      sgcTraderLog.Info('Kraken', 'amend ' + vId + ' accepted, amend id ' +
        aAnswer.AmendId)
    else
      ReportMessage(bekError, '', 'Amend ' + vId + ': ' + aAnswer.Error);
  end
  else if (aAnswer.Method = 'cancel_order') and not aAnswer.Success then
  begin
    for i := 0 to High(vIds) do
      if Pos('Unknown order', aAnswer.Error) > 0 then
        DoCancelUnknown(vIds[i], aAnswer.Error)
      else
        ApplyCancelReject(vIds[i], aAnswer.Error);
  end
  else if aAnswer.Method = 'cancel_all' then
  begin
    if aAnswer.Success then
      ReportMessage(bekInfo, '', 'Cancel all: Kraken canceled ' +
        IntToStr(aAnswer.Count) + ' orders, waiting for their final status')
    else
      for i := 0 to High(vIds) do
        ApplyCancelReject(vIds[i], aAnswer.Error);
  end;
end;

procedure TsgcTraderBroker_Kraken.DoHandleExecutions(const aRaw: string);
var
  vExecs: TsgcTraderKrakenExecs;
  vOrder: TsgcTraderOrder;
  vFill: TsgcTraderFill;
  vCid: string;
  vKnown, vIsFill: Boolean;
  i: Integer;
begin
  if not sgcTraderKrakenParseExecutions(aRaw, vExecs) then
  begin
    ReportMessage(bekError, '', 'Kraken executions: malformed message');
    Exit;
  end;
  // ... the sequence of the subscription: a lost message is logged, the
  // ... next connection reconciles
  if not vExecs.IsSnapshot and (FExecSeq > 0) and
    (vExecs.Sequence > FExecSeq + 1) then
    sgcTraderLog.Warn('Kraken', 'executions: sequence ' + IntToStr(FExecSeq) +
      ' followed by ' + IntToStr(vExecs.Sequence));
  if vExecs.Sequence > 0 then
    FExecSeq := vExecs.Sequence;
  for i := 0 to High(vExecs.Items) do
  begin
    vCid := DoClientIdOf(vExecs.Items[i]);
    if vCid = '' then
      Continue;
    vKnown := Orders.TryGetByClientId(vCid, vOrder);
    if not vKnown then
    begin
      vOrder := Default (TsgcTraderOrder);
      vOrder.ClientOrderId := vCid;
    end;
    vIsFill := sgcTraderKrakenMergeExec(vExecs.Items[i], vOrder, vFill);
    // ... a trade of an order the store does not hold (snap_trades of an
    // ... order closed earlier) gives its fill only
    if (vKnown or (vExecs.Items[i].OrderQty <> '')) and (vOrder.Symbol <> '')
    then
      ApplyOrderUpdate(vOrder);
    if vIsFill then
      DoApplyFillOnce(vFill);
  end;
end;

procedure TsgcTraderBroker_Kraken.DoHandleBalances(const aRaw: string);
var
  vBalances: TArray<TsgcTraderBalance>;
  i: Integer;
begin
  if not sgcTraderKrakenParseBalances(aRaw, vBalances) then
  begin
    ReportMessage(bekError, '', 'Kraken balances: malformed message');
    Exit;
  end;
  for i := 0 to High(vBalances) do
    ApplyBalance(vBalances[i]);
end;

procedure TsgcTraderBroker_Kraken.DoApplyFillOnce(const aFill: TsgcTraderFill);
var
  vSum: TsgcTraderDecimal;
begin
  // ... engine thread: a trade is applied once, from the push or REST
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

procedure TsgcTraderBroker_Kraken.DoCheckFills(const aOrder: TsgcTraderOrder;
const aTradeIds: TArray<string>);
var
  vSum: TsgcTraderDecimal;
begin
  // ... the filled quantity of the order (reconcile or query by client id)
  // ... is larger than the sum of the fills already applied: the trades
  // ... made while the private stream was down are read over REST
  if (aOrder.ExchangeOrderId = '') or (aOrder.FilledQty.Sign <= 0) then
    Exit;
  if not FFillQty.TryGetValue(aOrder.ExchangeOrderId, vSum) then
    vSum := TsgcTraderDecimal.Zero;
  if aOrder.FilledQty > vSum then
    DoFetchFills(aOrder, aTradeIds);
end;

procedure TsgcTraderBroker_Kraken.DoFetchFills(const aOrder: TsgcTraderOrder;
const aTradeIds: TArray<string>);
var
  vInstrument: TsgcTraderInstrument;
  vOrder: TsgcTraderOrder;
  vIds: TArray<string>;
  vQuote: string;
  i: Integer;
begin
  if not Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) then
    Exit;
  vOrder := aOrder;
  vQuote := vInstrument.Symbol.Quote;
  // ... only the trades not applied yet
  vIds := nil;
  for i := 0 to High(aTradeIds) do
    if not FFillIds.ContainsKey(aOrder.ExchangeOrderId + ':' + aTradeIds[i])
    then
      vIds := vIds + [aTradeIds[i]];
  if (Length(aTradeIds) > 0) and (Length(vIds) = 0) then
    Exit;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight, DoWeight],
    procedure(aClient: TObject)
    var
      vRows, vTrades: TArray<TsgcTraderKrakenExec>;
      vList, vPart: TArray<string>;
      vJoined: string;
      vPages, k: Integer;
    begin
      vList := vIds;
      // ... the trade list of the order when the answer had none
      if Length(vList) = 0 then
      begin
        vRows := sgcTraderKrakenParseRestOrders(DoFetchPrivate(aClient,
          'POST ' + CS_PATH_QUERY_ORDERS + '?txid=' + vOrder.ExchangeOrderId +
          '&trades=true', function(aApi: TsgcHTTP_API_Kraken_Rest): string
          begin
            Result := aApi.QueryOrders(vOrder.ExchangeOrderId, True);
          end));
        for k := 0 to High(vRows) do
          if vRows[k].OrderId = vOrder.ExchangeOrderId then
            vList := vRows[k].TradeIds;
      end;
      vTrades := nil;
      vPages := 0;
      k := 0;
      while k < Length(vList) do
      begin
        if vPages >= CS_SGCTRADER_KRAKEN_MAX_FILL_PAGES then
          raise EsgcTraderBroker.Create('too many fill pages');
        vPart := Copy(vList, k, CS_SGCTRADER_KRAKEN_TRADES_PER_QUERY);
        vJoined := string.Join(',', vPart);
        vTrades := vTrades + sgcTraderKrakenParseRestTrades
          (DoFetchPrivate(aClient, 'POST ' + CS_PATH_QUERY_TRADES + '?txid=' +
          vJoined, function(aApi: TsgcHTTP_API_Kraken_Rest): string
          begin
            Result := aApi.QueryTrades(vJoined);
          end));
        Inc(vPages);
        Inc(k, CS_SGCTRADER_KRAKEN_TRADES_PER_QUERY);
      end;
      PostCommand(procedure
        var
          vCopy: TsgcTraderOrder;
          vFill: TsgcTraderFill;
          j: Integer;
        begin
          for j := 0 to High(vTrades) do
            if vTrades[j].OrderId = vOrder.ExchangeOrderId then
            begin
              vCopy := vOrder;
              if sgcTraderKrakenMergeExec(vTrades[j], vCopy, vFill) then
              begin
                // ... REST reports the fee in the quote currency
                vFill.FeeAsset := vQuote;
                DoApplyFillOnce(vFill);
              end;
            end;
        end);
    end, DoRestError('Fills', aOrder.Symbol)));
end;

procedure TsgcTraderBroker_Kraken.DoReconcile(aGeneration: Integer);
begin
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight, DoWeight],
    procedure(aClient: TObject)
    var
      vRows: TArray<TsgcTraderKrakenExec>;
      vBalances: TArray<TsgcTraderBalance>;
    begin
      vRows := sgcTraderKrakenParseRestOrders(DoFetchPrivate(aClient,
        'POST ' + CS_PATH_OPEN_ORDERS + '?trades=true',
        function(aApi: TsgcHTTP_API_Kraken_Rest): string
        begin
          Result := aApi.GetOpenOrders(True);
        end));
      vBalances := sgcTraderKrakenParseRestBalance(DoFetchPrivate(aClient,
        'POST ' + CS_PATH_BALANCE,
        function(aApi: TsgcHTTP_API_Kraken_Rest): string
        begin
          Result := aApi.GetAccountBalance;
        end));
      PostCommand(procedure
        var
          vOrders: TArray<TsgcTraderOrder>;
          vIds: TArray<TArray<string>>;
          vOrder: TsgcTraderOrder;
          vSkipped, k: Integer;
        begin
          vOrders := nil;
          vIds := nil;
          vSkipped := 0;
          for k := 0 to High(vRows) do
            if DoMapRest(vRows[k], vOrder) then
            begin
              vOrders := vOrders + [vOrder];
              SetLength(vIds, Length(vIds) + 1);
              vIds[High(vIds)] := vRows[k].TradeIds;
            end
            else
              Inc(vSkipped);
          if vSkipped > 0 then
            sgcTraderLog.Info('Kraken', IntToStr(vSkipped) +
              ' open orders of pairs without a v2 symbol skipped');
          CompleteReconcile(aGeneration, True, vOrders, [], vBalances);
          // ... fills made while the private stream was down
          for k := 0 to High(vOrders) do
            DoCheckFills(vOrders[k], vIds[k]);
        end);
    end, procedure(E: Exception)
    var
      vReason: string;
    begin
      vReason := 'Reconcile: ' + DoErrorText(E);
      PostCommand(procedure
        begin
          CompleteReconcile(aGeneration, False, [], [], [], vReason);
        end);
    end));
end;

procedure TsgcTraderBroker_Kraken.DoSendOrder(const aOrder: TsgcTraderOrder);
var
  vInstrument: TsgcTraderInstrument;
  vOrder: TsgcWSKrakenV2Order;
begin
  // ... raises for an order the venue cannot place: the base rejects it
  if not Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aOrder.Symbol);
  if not DoCanTrade then
    raise EsgcTraderBroker.Create('Kraken: the private stream is not ready');
  if not(aOrder.OrderType in [totMarket, totLimit]) then
    raise EsgcTraderBroker.Create('Kraken: market and limit orders only');
  // ... reduce_only is for margin positions, never sent on spot
  if aOrder.ReduceOnly then
    raise EsgcTraderBroker.Create('Kraken spot: no reduce only orders');
  vOrder := TsgcWSKrakenV2Order.Create;
  try
    vOrder.Symbol := vInstrument.NativeSymbol;
    if aOrder.Side = tsBuy then
      vOrder.Side := kosBuy
    else
      vOrder.Side := kosSell;
    vOrder.OrderQty := aOrder.Qty.ToString;
    vOrder.ClOrdId := aOrder.ClientOrderId;
    if aOrder.OrderType = totMarket then
      vOrder.OrderType := kotMarket
    else
    begin
      vOrder.OrderType := kotLimit;
      vOrder.LimitPrice := aOrder.Price.ToString;
      case aOrder.TimeInForce of
        ttfIOC:
          vOrder.TimeInForce := 'ioc';
        ttfFOK:
          vOrder.TimeInForce := 'fok';
        ttfPostOnly:
          vOrder.PostOnly := True;
      end;
    end;
    DoTradingWS.AddOrder(vOrder);
    DoTrack('a', [aOrder.ClientOrderId]);
  finally
    vOrder.Free;
  end;
end;

procedure TsgcTraderBroker_Kraken.DoSendAmend(const aOrder: TsgcTraderOrder;
const aNewPrice, aNewQty: TsgcTraderDecimal);
var
  vPrice, vQty: string;
  vPostOnly: Boolean;
begin
  if not DoCanTrade then
    raise EsgcTraderBroker.Create('Kraken: the private stream is not ready');
  vPrice := '';
  vQty := '';
  if (aNewPrice.Sign > 0) and (aNewPrice <> aOrder.Price) then
    vPrice := aNewPrice.ToString;
  if (aNewQty.Sign > 0) and (aNewQty <> aOrder.Qty) then
    vQty := aNewQty.ToString;
  if (vPrice = '') and (vQty = '') then
    raise EsgcTraderBroker.Create('Amend ' + aOrder.ClientOrderId +
      ': nothing to change');
  // ... a native amend: the ids and the queue priority stay; post_only
  // ... refuses a new price that would take
  vPostOnly := aOrder.TimeInForce = ttfPostOnly;
  if (aOrder.ExchangeOrderId <> '') and
    (aOrder.ClientOrderId = aOrder.ExchangeOrderId) then
    DoTradingWS.AmendOrder(aOrder.ExchangeOrderId, vQty, vPrice, '', '',
      vPostOnly)
  else
    DoTradingWS.AmendOrderByClOrdId(aOrder.ClientOrderId, vQty, vPrice, '', '',
      vPostOnly);
  DoTrack('m', [aOrder.ClientOrderId]);
end;

procedure TsgcTraderBroker_Kraken.DoSendCancel(const aOrder: TsgcTraderOrder);
var
  vId: string;
begin
  vId := aOrder.ClientOrderId;
  if not DoCanTrade then
  begin
    PostCommand(procedure
      begin
        ApplyCancelReject(vId, 'Kraken: the private stream is not ready');
      end);
    Exit;
  end;
  // ... an order placed without cl_ord_id is canceled by its order id
  if (aOrder.ExchangeOrderId <> '') and
    (aOrder.ClientOrderId = aOrder.ExchangeOrderId) then
    DoTradingWS.CancelOrder([aOrder.ExchangeOrderId])
  else
    DoTradingWS.CancelOrderByClOrdId([aOrder.ClientOrderId]);
  DoTrack('c', [vId]);
end;

function TsgcTraderBroker_Kraken.DoSendCancelAll(const aSymbol: string;
const aOrders: TArray<TsgcTraderOrder>): Boolean;
var
  vIds: TArray<string>;
  i: Integer;
begin
  Result := DoCanTrade;
  if not Result then
    Exit;
  if aSymbol = '' then
  begin
    // ... every open order of the account: cancel_all has no symbol filter
    vIds := nil;
    for i := 0 to High(aOrders) do
      vIds := vIds + [aOrders[i].ClientOrderId];
    DoTradingWS.CancelAll;
    DoTrack('x', vIds);
    Exit;
  end;
  // ... one symbol: a cancel_order per order of the reconciled list; the
  // ... executions channel reports every final status
  for i := 0 to High(aOrders) do
    DoSendCancel(aOrders[i]);
end;

procedure TsgcTraderBroker_Kraken.DoQueryOrder(const aOrder: TsgcTraderOrder);
begin
  DoQueryByClientId(aOrder, False);
end;

procedure TsgcTraderBroker_Kraken.DoCancelUnknown(const aClientOrderId,
  aReason: string);
var
  vOrder: TsgcTraderOrder;
  vText: string;
begin
  // Kraken does not know the order as open: it was filled or canceled before
  // the cancel arrived. The order is read by client order id, the cancel is
  // never resent.
  if not Orders.TryGetByClientId(aClientOrderId, vOrder) then
    Exit;
  vText := 'Cancel ' + aClientOrderId + ' rejected: ' + aReason;
  sgcTraderLog.Warn('Kraken', vText);
  ReportMessage(bekInfo, vOrder.Symbol, vText);
  // ... back to the open status without a message, the query sets the final
  ApplyCancelReject(aClientOrderId, '');
  DoQueryByClientId(vOrder, True);
end;

procedure TsgcTraderBroker_Kraken.DoCancelNotFound(const aClientOrderId,
  aSymbol: string);
var
  vOrder: TsgcTraderOrder;
begin
  // ... final so long ago that Kraken no longer lists it
  if not Orders.TryGetByClientId(aClientOrderId, vOrder) or
    (vOrder.Status in [tosFilled, tosCanceled, tosRejected, tosExpired]) then
    Exit;
  vOrder.Status := tosCanceled;
  ApplyOrderUpdate(vOrder);
  ReportMessage(bekInfo, aSymbol, 'cancel: ' + aClientOrderId +
    ' already final (not found)');
end;

procedure TsgcTraderBroker_Kraken.DoQueryByClientId(const aOrder
  : TsgcTraderOrder; aAfterCancel: Boolean);
var
  vAfter, vByTxId: Boolean;
  vId, vTxId, vSymbol, vKey: string;
begin
  vAfter := aAfterCancel;
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  vTxId := aOrder.ExchangeOrderId;
  // ... an order of sgcTrader by its cl_ord_id (the QueryOrders filter of
  // ... 30 Sep 2026); an order placed without one by its order id
  vByTxId := (vTxId <> '') and (vTxId = vId);
  if vByTxId then
    vKey := 'POST ' + CS_PATH_QUERY_ORDERS + '?txid=' + vTxId + '&trades=true'
  else
    vKey := 'POST ' + CS_PATH_QUERY_ORDERS + '?trades=true&cl_ord_id=' + vId;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vRows: TArray<TsgcTraderKrakenExec>;
      vRow: TsgcTraderKrakenExec;
      vFound: Boolean;
      k: Integer;
    begin
      vFound := False;
      vRow := Default (TsgcTraderKrakenExec);
      try
        vRows := sgcTraderKrakenParseRestOrders(DoFetchPrivate(aClient, vKey,
          function(aApi: TsgcHTTP_API_Kraken_Rest): string
          begin
            if vByTxId then
              Result := aApi.QueryOrders(vTxId, True)
            else
              Result := aApi.QueryOrders('', True, '', vId);
          end));
        for k := 0 to High(vRows) do
          if not vFound and (not vByTxId or (vRows[k].OrderId = vTxId)) then
          begin
            vRow := vRows[k];
            vFound := True;
          end;
      except
        // ... an unknown or invalid order is a not found
        on E: EsgcTraderKrakenVenue do
        begin
          if (Pos('Unknown order', E.Message) = 0) and (Pos('Invalid order',
            E.Message) = 0) then
            raise;
          vFound := False;
        end;
      end;
      // ... the filter answered this order: its client id is the one asked
      if vFound and not vByTxId and (vRow.ClOrdId = '') then
        vRow.ClOrdId := vId;
      PostCommand(procedure
        var
          vOrder: TsgcTraderOrder;
        begin
          if not vFound or not DoMapRest(vRow, vOrder) then
          begin
            if vAfter then
              DoCancelNotFound(vId, vSymbol)
            else
              ApplyOrderNotFound(vId, 'Not found at Kraken');
            Exit;
          end;
          ApplyOrderUpdate(vOrder);
          // ... fills the order made while the private stream was down
          DoCheckFills(vOrder, vRow.TradeIds);
          if vAfter and (vOrder.Status in [tosFilled, tosCanceled, tosRejected,
            tosExpired]) then
            ReportMessage(bekInfo, vSymbol, 'cancel: ' + vId +
              ' already final (' + sgcTraderEnumToStr(vOrder.Status) + ')');
        end);
    end, procedure(E: Exception)
    var
      vReason: string;
    begin
      vReason := DoErrorText(E);
      PostCommand(procedure
        begin
          ApplyQueryFailed(vId, vReason);
        end);
    end));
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

function TsgcTraderBroker_Kraken.DoDropPublic: Boolean;
begin
  Result := True;
  // ... a replay has no socket: the down item its OnDisconnect pushes
  if Offline then
  begin
    DoSocketPush(CS_SGCTRADER_KRAKEN_CH_PUBLIC_CONN,
      CS_SGCTRADER_KRAKEN_CONN_DOWN, False);
    Exit;
  end;
  // ... the socket closes under the client and its WatchDog reconnects;
  // ... a connection already down is reconnecting
  if (FSink <> nil) and (FSink.FClient <> nil) then
    DoDropConnection(FSink.FClient);
end;

end.
