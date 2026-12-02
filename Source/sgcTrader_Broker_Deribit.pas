{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Broker_Deribit;

{$I sgcVer.inc}
{ Deribit adapter, public half (market data, no keys). USDC settled linear
  perpetuals and the spot pairs; inverse instruments, dated futures and
  options are out of v1.1 (sgcTrader_Deribit_Parse).
  - REST (a TsgcHTTP_API_Deribit per REST worker, www.deribit.com or
  test.deribit.com with TestNet): GetTime (one clock sample, ms),
  GetInstruments currency USDC kind future and currency any kind spot,
  GetTradingViewChartData (candles; a page ends at the requested end time,
  status no_data ends the history with the bekInfo "Candles: no more
  history").
  - WebSocket JSON-RPC (a TsgcWS_API_Deribit without ApiKey on a
  TsgcWebSocketClient): book.(name).100ms (SubscribeBookChange), trades,
  ticker and chart.trades.(name).(resolution). Every message reaches the
  engine raw (RawMessages) and the adapter sends every subscription again on
  each new connection (the component Resubscribe is off).
  - Keepalive (https://docs.deribit.com/articles/connection-management-best-practices):
  Deribit.HeartbeatInterval makes the component send public/set_heartbeat
  after every connect, and the component itself answers every test_request
  with public/test (IsInternalMessage, RawMessages included), otherwise the
  venue closes the session. The adapter only counts a test_request as
  liveness: a live run (2026-11-28) with an answer of the adapter as well
  sent two public/test per test_request, without it one, and the session
  stayed up. The client HeartBeat sends public/test too (Ping of the
  component), so a healthy session rarely gets a test_request.
  - Book: bspDeribit (sgcTrader_OrderBook): the snapshot of a subscribe
  replaces the book, every change must carry prev_change_id equal to the
  change_id applied before; a gap unsubscribes and subscribes the book
  again, which brings a new snapshot. No checksum is documented.
  - Trades: a trade_seq at or below the last one applied is dropped. Spot
  pairs routed to Coinbase Exchange serve no public trade tape.
  - Ticker: a perpetual ticker also carries funding_8h, mark and index
  price (ApplyFunding); funding is continuous, NextTime stays 0.
  - Private (with SetCredentials): a second TsgcWS_API_Deribit on its own
  client authenticates on every connect with the client_signature grant
  (Deribit.GrantType dgtClientSignature, HMAC SHA256 of timestamp and nonce:
  the secret never travels) and refreshes its token (library). The adapter
  then sends one private/subscribe for user.orders.any.any.raw,
  user.trades.any.any.raw, user.portfolio.any and
  user.changes.future.USDC.raw (positions, sent with a trade); the answer
  naming the four channels makes the session ready and the base reconciles
  over REST (TsgcHTTP_API_Deribit with the same grant):
  get_open_orders_by_currency any, get_positions USDC future and
  get_account_summary of USDC and of both coins of every spot pair.
  - Orders over the private WebSocket (SendRequest, the answer carries the
  request id): private/buy and private/sell (limit or market; post only
  always with reject_post_only, IOC, FOK, reduce only on perpetuals),
  private/edit (edit_by_label before the order id is known) as the native
  amend, private/cancel (cancel_by_label), cancel_all and
  cancel_all_by_instrument. The label is the client order id (up to 64
  characters, unique per order); after a timeout the order is read with
  get_order_state_by_label, never sent again. A cancel answered
  not_open_order or order_not_found reads the order by label. Amounts are
  in the base coin (contract size 1 on the USDC perpetuals). }

interface

uses
  System.SysUtils, System.Classes, System.SyncObjs, System.StrUtils,
  System.Generics.Collections,
  // sgc
  sgcWebSocket_Types, sgcTCP_Classes, sgcWebSocket_Classes,
  sgcWebSocket_Classes_Indy, sgcWebSocket, sgcWebSocket_APIs, sgcHTTP_API,
  sgcHTTP_API_Deribit, sgcWebSocket_API_Deribit, sgcTrader_Decimal,
  sgcTrader_Types, sgcTrader_Instruments, sgcTrader_OrderBook,
  sgcTrader_Candles, sgcTrader_RateLimit, sgcTrader_Clock, sgcTrader_Broker,
  sgcTrader_Timeouts,
  sgcTrader_Deribit_Parse;

const
  { label: up to 64 characters (private-buy) }
  CS_SGCTRADER_DERIBIT_CLIENT_ID_LEN = 64;
  CS_SGCTRADER_DERIBIT_BOOK_INTERVAL = '100ms';
  { a local limit of the public REST requests (bucket "rest"); the venue
    refills 20 requests per second }
  CS_SGCTRADER_DERIBIT_BUCKET_REST = 'rest';
  CS_SGCTRADER_DERIBIT_REST_PER_WINDOW = 10;
  CS_SGCTRADER_DERIBIT_REST_WINDOW_MS = 1000;
  CS_SGCTRADER_DERIBIT_RECONNECT_FIRST_S = 5;
  CS_SGCTRADER_DERIBIT_RECONNECT_MAX_S = 60;
  CS_SGCTRADER_DERIBIT_PING_S = 20;
  { public/set_heartbeat interval, 10 to 300 s }
  CS_SGCTRADER_DERIBIT_HEARTBEAT_S = 30;
  { bars per chart request (the venue states no limit) }
  CS_SGCTRADER_DERIBIT_CHART_MAX = 1000;
  CS_SGCTRADER_DERIBIT_CH_PUBLIC = 'pub';
  CS_SGCTRADER_DERIBIT_CH_PUBLIC_CONN = 'pubconn';
  CS_SGCTRADER_DERIBIT_CH_PRIVATE = 'priv';
  CS_SGCTRADER_DERIBIT_CH_PRIVATE_CONN = 'privconn';
  CS_SGCTRADER_DERIBIT_CONN_UP = 'up';
  CS_SGCTRADER_DERIBIT_CONN_DOWN = 'down';
  CS_SGCTRADER_DERIBIT_CONN_ERROR = 'error ';
  CS_SGCTRADER_DERIBIT_CONN_CLOSED = 'closed ';
  CS_SGCTRADER_DERIBIT_NO_HISTORY = 'Candles: no more history';
  CS_SGCTRADER_DERIBIT_NOT_READY = 'Deribit: the private stream is not ready';

type
  TsgcTraderBroker_Deribit = class(TsgcTraderBroker)
  private type
    TStreamEntry = record
      Symbol: string;
      Native: string;
      Stream: TsgcTraderStream;
      Interval: TsgcTraderInterval;
      Resolution: string;
      { the connection holds it (its subscribe was sent) }
      Sent: Boolean;
    end;

    { owns one client and its API component; its socket events reach the
      engine only while its generation is the current one }
    TSink = class
    private
      FBroker: TsgcTraderBroker_Deribit;
      FWS: TsgcWS_API_Deribit;
      FClient: TsgcWebSocketClient;
      FGeneration: Integer;
      FPrivate: Boolean;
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
    FTestNet: Boolean;
    FSink: TSink;
    FRetired: TsgcTraderRetiredSinks;
    FGen: Integer;
    { engine worker only }
    FUp: Boolean;
    FStreams: TDictionary<string, TStreamEntry>;
    { by instrument_name }
    FMarkets: TDictionary<string, TsgcTraderDeribitMarket>;
    FLastTradeSeqs: TDictionary<string, Int64>;
    FBook: TsgcTraderDeribitBookUpdate;
    FCredLock: TCriticalSection;
    FApiKey: string;
    FApiSecret: string;
    FPriv: TSink;
    FPrivGen: Integer;
    { engine worker only }
    FPrivUp: Boolean;
    FAuthed: Boolean;
    FPrivReady: Boolean;
    FSubId: Integer;
    { request id of a trading request: its kind (a buy or sell, m edit, c
      cancel, x cancel all), "|" and the client order ids }
    FReqs: TDictionary<Int64, string>;
    { trade_id of the applied fills }
    FFillIds: TDictionary<string, Boolean>;
    function DoWeight: TsgcTraderRateCost;
    function DoFetch(aClient: TObject; const aKey: string;
      const aCall: TFunc<TsgcHTTP_API_Deribit, string>): string;
    function DoErrorText(E: Exception): string;
    function DoRestError(const aWhat, aSymbol: string): TsgcTraderRestError;
    function DoStreamKey(aStream: TsgcTraderStream;
      const aNative, aResolution: string): string;
    function DoCreateSink(aPrivate: Boolean): TSink;
    procedure DoRetire;
    procedure DoSocketPush(const aChannel, aRaw: string; aPrivate: Boolean);
    function DoCanWrite: Boolean;
    procedure DoSendStream(const aEntry: TStreamEntry; aSubscribe: Boolean);
    procedure DoSendAll;
    procedure DoMarkUnsent;
    procedure DoApplyInstruments(const aLists
      : array of TsgcTraderDeribitInstruments);
    procedure DoHandleTrades(const aRaw: string;
      const aMarket: TsgcTraderDeribitMarket);
    procedure DoHandleSubscription(const aRaw: string;
      const aRoute: TsgcTraderDeribitRoute);
    procedure DoHandlePublic(const aRaw: string);
    procedure DoHandleConn(const aRaw: string);
    function DoFetchPrivate(aClient: TObject; const aKey: string;
      const aCall: TFunc<TsgcHTTP_API_Deribit, string>): string;
    procedure DoRetirePrivate;
    function DoCanTrade: Boolean;
    procedure DoTrack(aRequestId: Integer; const aKind: string;
      const aIds: array of string);
    procedure DoSubscribePrivate;
    function DoMapOrder(const aRow: TsgcTraderDeribitOrderRow;
      out aOrder: TsgcTraderOrder): Boolean;
    procedure DoApplyOrderRow(const aRow: TsgcTraderDeribitOrderRow);
    procedure DoApplyFills(const aRows: TArray<TsgcTraderDeribitFillRow>);
    procedure DoHandleSubscribed(const aAnswer: TsgcTraderDeribitAnswer);
    procedure DoHandleAnswer(const aAnswer: TsgcTraderDeribitAnswer);
    procedure DoHandlePrivateData(const aRaw: string;
      const aRoute: TsgcTraderDeribitRoute);
    procedure DoHandlePrivate(const aRaw: string);
    procedure DoHandlePrivateConn(const aRaw: string);
    procedure DoQueryByLabel(const aOrder: TsgcTraderOrder;
      aAfterCancel: Boolean);
    procedure DoCancelUnknown(const aClientOrderId, aReason: string);
    procedure DoCancelNotFound(const aClientOrderId, aSymbol: string);
  protected
    procedure DoTick; override;
    procedure DoConnectPublic; override;
    procedure DoConnectPrivate; override;
    procedure DoDisconnect; override;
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
    procedure DoSendAmend(const aOrder: TsgcTraderOrder;
      const aNewPrice, aNewQty: TsgcTraderDecimal); override;
    function DoSendCancelAll(const aSymbol: string;
      const aOrders: TArray<TsgcTraderOrder>): Boolean; override;
    procedure DoResyncBook(const aSymbol: string); override;
    function DoDropPublic: Boolean; override;
    function DoPublicKeepAliveMs: Int64; override;
    function DoSequencePolicy(const aSymbol: string)
      : TsgcTraderBookSeqPolicy; override;
  public
    constructor Create(const aBrokerId, aProfile: string;
      const aTimeSource: TsgcTraderTimeSource = nil);
    destructor Destroy; override;
    procedure SetCredentials(const aApiKey, aApiSecret: string);
    function SupportedOrderKinds: TsgcTraderOrderKinds; override;
    { test.deribit.com instead of www.deribit.com; set before Start }
    property TestNet: Boolean read FTestNet write FTestNet;
  end;

implementation

uses
  // sgc
  sgcWebSocket_Client_Base, sgcTrader_Log;

const
  { longest wait of the destructor for a start or stop thread of a client }
  CS_SGCTRADER_DERIBIT_QUIESCE_MS = 30000;
  CS_PATH_TIME = '/public/get_time';
  CS_PATH_INSTRUMENTS = '/public/get_instruments';
  CS_PATH_CHART = '/public/get_tradingview_chart_data';
  CS_PATH_OPEN_ORDERS = '/private/get_open_orders_by_currency';
  CS_PATH_POSITIONS = '/private/get_positions';
  CS_PATH_ACCOUNT = '/private/get_account_summary';
  CS_PATH_BY_LABEL = '/private/get_order_state_by_label';
  CS_PATH_ORDER_STATE = '/private/get_order_state';
  { one private/subscribe; positions come with user.changes (only when a
    trade occurs, 15.09.2026 release) and with every reconcile }
  CS_SGCTRADER_DERIBIT_PRIVATE_CHANNELS: array [0 .. 3] of string =
    ('user.orders.any.any.raw', 'user.trades.any.any.raw', 'user.portfolio.any',
    'user.changes.future.USDC.raw');

type
  TsgcTraderDeribitWS = class(TsgcWS_API_Deribit)
  public
    property NotifyEvents;
  end;

  { the client of a sink: TsgcTraderWSClient tracks its start and stop
    requests }
  TsgcTraderDeribitClient = class(TsgcTraderWSClient)
  end;

  TsgcTraderDeribitLevels = array [0 .. $FFFFFF] of TsgcTraderBookLevel;
  PsgcTraderDeribitLevels = ^TsgcTraderDeribitLevels;

procedure DoSetupSocket(aClient: TsgcWebSocketClient; aWS: TsgcWS_API_Deribit;
  aTestNet: Boolean);
begin
  aClient.NotifyEvents := neNoSync;
  aClient.TLSOptions.IOHandler := iohSChannel;
  sgcTraderSetConnectTimeouts(aClient);
  aClient.WatchDog.Interval := CS_SGCTRADER_DERIBIT_RECONNECT_FIRST_S;
  aClient.WatchDog.MaxInterval := CS_SGCTRADER_DERIBIT_RECONNECT_MAX_S;
  aClient.WatchDog.Backoff := wdbExponential;
  aClient.WatchDog.BackoffMultiplier := 2;
  aClient.WatchDog.Jitter := 0;
  aClient.WatchDog.Attempts := 0;
  aClient.WatchDog.Enabled := True;
  aClient.HeartBeat.Interval := CS_SGCTRADER_DERIBIT_PING_S;
  aClient.HeartBeat.Enabled := True;
  // ... NotifyEvents is protected in the component: the subclass publishes it
  TsgcTraderDeribitWS(aWS).NotifyEvents := neNoSync;
  aWS.RawMessages := True;
  aWS.Deribit.Resubscribe := False;
  aWS.Deribit.TestNet := aTestNet;
  // ... public/set_heartbeat after every connect (SetHeartbeat)
  aWS.Deribit.HeartbeatInterval := CS_SGCTRADER_DERIBIT_HEARTBEAT_S;
  aWS.Deribit.ApiKey := '';
  aWS.Client := aClient;
end;

{ TsgcTraderBroker_Deribit.TSink }

destructor TsgcTraderBroker_Deribit.TSink.Destroy;
begin
  if FClient <> nil then
  begin
    FClient.WatchDog.Enabled := False;
    // ... a start or stop thread may still be queued or connecting
    TsgcTraderWSClient(FClient).WaitIdle(CS_SGCTRADER_DERIBIT_QUIESCE_MS);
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

function TsgcTraderBroker_Deribit.TSink.DoCurrent: Boolean;
begin
  // ... an aligned Integer read is atomic
  if FPrivate then
    Result := FGeneration = FBroker.FPrivGen
  else
    Result := FGeneration = FBroker.FGen;
end;

procedure TsgcTraderBroker_Deribit.TSink.DoPush(const aChannel, aRaw: string);
var
  vChannel: string;
begin
  if not DoCurrent then
    Exit;
  vChannel := aChannel;
  // ... the private client pushes to the private channels
  if FPrivate then
    if aChannel = CS_SGCTRADER_DERIBIT_CH_PUBLIC then
      vChannel := CS_SGCTRADER_DERIBIT_CH_PRIVATE
    else
      vChannel := CS_SGCTRADER_DERIBIT_CH_PRIVATE_CONN;
  FBroker.DoSocketPush(vChannel, aRaw, FPrivate);
end;

procedure TsgcTraderBroker_Deribit.TSink.DoStart;
begin
  TsgcTraderWSClient(FClient).Request(True);
end;

procedure TsgcTraderBroker_Deribit.TSink.DoStop;
begin
  TsgcTraderWSClient(FClient).Request(False);
end;

function TsgcTraderBroker_Deribit.TSink.DoStopped: Boolean;
begin
  // ... Active reads the connection pointer of the client, it does not
  // ... touch the socket
  Result := (FClient = nil) or (TsgcTraderWSClient(FClient).Idle and
    not FClient.Active);
end;

procedure TsgcTraderBroker_Deribit.TSink.OnConnect
  (Connection: TsgcWSConnection);
begin
  if DoCurrent then
    DoPush(CS_SGCTRADER_DERIBIT_CH_PUBLIC_CONN, CS_SGCTRADER_DERIBIT_CONN_UP)
  else
    // ... a start that ran after the stop of a retired client: close it
    DoStop;
end;

procedure TsgcTraderBroker_Deribit.TSink.OnDisconnect
  (Connection: TsgcWSConnection; Code: Integer);
begin
  DoPush(CS_SGCTRADER_DERIBIT_CH_PUBLIC_CONN, CS_SGCTRADER_DERIBIT_CONN_DOWN);
end;

procedure TsgcTraderBroker_Deribit.TSink.OnMessage(Connection: TsgcWSConnection;
  const Text: string);
begin
  DoPush(CS_SGCTRADER_DERIBIT_CH_PUBLIC, Text);
end;

procedure TsgcTraderBroker_Deribit.TSink.OnError(Connection: TsgcWSConnection;
  const Error: string);
begin
  DoPush(CS_SGCTRADER_DERIBIT_CH_PUBLIC_CONN,
    CS_SGCTRADER_DERIBIT_CONN_ERROR + Error);
end;

procedure TsgcTraderBroker_Deribit.TSink.OnException
  (Connection: TsgcWSConnection; E: Exception);
begin
  // ... a failed connect arrives here; a graceful close is a disconnect
  DoPush(CS_SGCTRADER_DERIBIT_CH_PUBLIC_CONN, sgcTraderSocketExceptionItem(E,
    CS_SGCTRADER_DERIBIT_CONN_ERROR, CS_SGCTRADER_DERIBIT_CONN_CLOSED));
end;

procedure TsgcTraderBroker_Deribit.TSink.OnBeforeWatchDog(Sender: TObject;
  var Handled: Boolean);
begin
  // ... the WatchDog keeps its timer and attempts; its start goes through
  // ... DoStart so the destructor knows about the thread
  Handled := True;
  if DoCurrent and not FClient.Active then
    DoStart;
end;

{ TsgcTraderBroker_Deribit }

constructor TsgcTraderBroker_Deribit.Create(const aBrokerId, aProfile: string;
  const aTimeSource: TsgcTraderTimeSource);
begin
  inherited Create(aBrokerId, aProfile, aTimeSource);
  SetCapabilities([bcSpot, bcLinearPerp, bcAmend, bcWSOrderEntry, bcTestnet],
    CS_SGCTRADER_DERIBIT_CLIENT_ID_LEN);
  RateLimiter.AddBucket(CS_SGCTRADER_DERIBIT_BUCKET_REST,
    CS_SGCTRADER_DERIBIT_REST_PER_WINDOW, CS_SGCTRADER_DERIBIT_REST_WINDOW_MS);
  FStreams := TDictionary<string, TStreamEntry>.Create;
  FMarkets := TDictionary<string, TsgcTraderDeribitMarket>.Create;
  FLastTradeSeqs := TDictionary<string, Int64>.Create;
  FRetired := TsgcTraderRetiredSinks.Create;
  FBook.Init(256);
  FCredLock := TCriticalSection.Create;
  FReqs := TDictionary<Int64, string>.Create;
  FFillIds := TDictionary<string, Boolean>.Create;
end;

destructor TsgcTraderBroker_Deribit.Destroy;
begin
  inherited;
  // ... Stop (inherited) retires the sink on the engine worker; a broker that
  // ... was never started may still hold one
  DoRetire;
  DoRetirePrivate;
  FRetired.Free;
  FFillIds.Free;
  FReqs.Free;
  FCredLock.Free;
  FLastTradeSeqs.Free;
  FMarkets.Free;
  FStreams.Free;
end;

function TsgcTraderBroker_Deribit.DoWeight: TsgcTraderRateCost;
begin
  Result := TsgcTraderRateCost.Create(CS_SGCTRADER_DERIBIT_BUCKET_REST, 1);
end;

function TsgcTraderBroker_Deribit.DoFetch(aClient: TObject; const aKey: string;
  const aCall: TFunc<TsgcHTTP_API_Deribit, string>): string;
var
  vCall: TFunc<TsgcHTTP_API_Deribit, string>;
begin
  vCall := aCall;
  Result := FetchRest(aClient, aKey, function(aRestClient: TObject): string
    begin
      try
        Result := vCall(TsgcHTTP_API_Deribit(aRestClient));
      except
        on E: EsgcHTTPAPIProtocolException do
          raise EsgcTraderBrokerHttp.Create(E.ErrorCode, E.RetryAfterMs,
            E.ErrorMessage);
      end;
    end);
end;

function TsgcTraderBroker_Deribit.DoErrorText(E: Exception): string;
begin
  if E is EsgcTraderBrokerHttp then
    Result := 'HTTP ' + IntToStr(EsgcTraderBrokerHttp(E).Status) + ' ' +
      Copy(EsgcTraderBrokerHttp(E).Body, 1, 200)
  else
    Result := E.Message;
end;

function TsgcTraderBroker_Deribit.DoRestError(const aWhat, aSymbol: string)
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

function TsgcTraderBroker_Deribit.DoStreamKey(aStream: TsgcTraderStream;
const aNative, aResolution: string): string;
begin
  Result := IntToStr(Ord(aStream)) + '|' + aNative;
  if aStream = stCandles then
    Result := Result + '|' + aResolution;
end;

function TsgcTraderBroker_Deribit.DoCreateSink(aPrivate: Boolean): TSink;
var
  vClient: TsgcTraderDeribitClient;
  vWS: TsgcTraderDeribitWS;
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
    vClient := TsgcTraderDeribitClient.Create(nil);
    Result.FClient := vClient;
    vWS := TsgcTraderDeribitWS.Create(nil);
    Result.FWS := vWS;
    vClient.OnConnect := Result.OnConnect;
    vClient.OnDisconnect := Result.OnDisconnect;
    vClient.OnMessage := Result.OnMessage;
    vClient.OnError := Result.OnError;
    vClient.OnException := Result.OnException;
    vClient.OnBeforeWatchDog := Result.OnBeforeWatchDog;
    DoSetupSocket(vClient, vWS, FTestNet);
    if aPrivate then
    begin
      // ... the component sends public/auth on every connect
      FCredLock.Enter;
      try
        vWS.Deribit.GrantType := dgtClientSignature;
        vWS.Deribit.ApiKey := FApiKey;
        vWS.Deribit.ApiSecret := FApiSecret;
      finally
        FCredLock.Leave;
      end;
    end;
  except
    Result.Free;
    raise;
  end;
end;

procedure TsgcTraderBroker_Deribit.DoRetire;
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

procedure TsgcTraderBroker_Deribit.DoSocketPush(const aChannel, aRaw: string;
aPrivate: Boolean);
begin
  PushInbound(aChannel, Clock.LocalNow, aRaw, aPrivate);
end;

function TsgcTraderBroker_Deribit.DoCanWrite: Boolean;
begin
  Result := FUp and (FSink <> nil);
end;

procedure TsgcTraderBroker_Deribit.DoSendStream(const aEntry: TStreamEntry;
aSubscribe: Boolean);
var
  vWS: TsgcWS_API_Deribit;
begin
  vWS := FSink.FWS;
  case aEntry.Stream of
    stBook:
      if aSubscribe then
        vWS.SubscribeBookChange(aEntry.Native,
          CS_SGCTRADER_DERIBIT_BOOK_INTERVAL)
      else
        vWS.UnSubscribeBookChange(aEntry.Native,
          CS_SGCTRADER_DERIBIT_BOOK_INTERVAL);
    stTrades:
      if aSubscribe then
        vWS.SubscribeTrades(aEntry.Native)
      else
        vWS.UnSubscribeTrades(aEntry.Native);
    stTicker:
      if aSubscribe then
        vWS.SubscribeTicker(aEntry.Native)
      else
        vWS.UnSubscribeTicker(aEntry.Native);
    stCandles:
      if aSubscribe then
        vWS.SubscribeCandle(aEntry.Native, aEntry.Resolution)
      else
        vWS.UnSubscribeCandle(aEntry.Native, aEntry.Resolution);
  end;
end;

procedure TsgcTraderBroker_Deribit.DoSendAll;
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
    DoSendStream(vEntry, True);
    vEntry.Sent := True;
    FStreams[vKeys[i]] := vEntry;
  end;
end;

procedure TsgcTraderBroker_Deribit.DoMarkUnsent;
var
  vKeys: TArray<string>;
  vEntry: TStreamEntry;
  i: Integer;
begin
  vKeys := FStreams.Keys.ToArray;
  for i := 0 to High(vKeys) do
  begin
    vEntry := FStreams[vKeys[i]];
    vEntry.Sent := False;
    FStreams[vKeys[i]] := vEntry;
  end;
end;

procedure TsgcTraderBroker_Deribit.DoTick;
begin
  inherited;
  // ... a stopped sink is freed once its stop has completed
  FRetired.Sweep(Clock.LocalNow);
end;

procedure TsgcTraderBroker_Deribit.DoConnectPublic;
begin
  // ... a replay pushes the conn items itself
  if Offline then
    Exit;
  if FSink = nil then
    FSink := DoCreateSink(False);
  // ... returns at once: every outcome comes back as a conn item
  FSink.DoStart;
end;

procedure TsgcTraderBroker_Deribit.DoDisconnect;
begin
  DoRetire;
  DoRetirePrivate;
  FUp := False;
  FPrivUp := False;
  FAuthed := False;
  FPrivReady := False;
  FReqs.Clear;
  // ... a new connection holds nothing: every stream is sent again
  DoMarkUnsent;
end;

procedure TsgcTraderBroker_Deribit.DoSubscribe(const aSymbol: string;
aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vInstrument: TsgcTraderInstrument;
  vStream: TsgcTraderStream;
  vEntry: TStreamEntry;
  vKey, vResolution: string;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) or
    not FMarkets.ContainsKey(vInstrument.NativeSymbol) then
    raise EsgcTraderBroker.Create('unknown instrument ' + aSymbol);
  vResolution := sgcTraderDeribitResolution(aInterval);
  if (stCandles in aStreams) and (vResolution = '') then
    raise EsgcTraderBroker.Create('Deribit has no candles of this interval');
  for vStream := Low(TsgcTraderStream) to High(TsgcTraderStream) do
  begin
    if not(vStream in aStreams) then
      Continue;
    vKey := DoStreamKey(vStream, vInstrument.NativeSymbol, vResolution);
    if FStreams.ContainsKey(vKey) then
      Continue;
    vEntry.Symbol := aSymbol;
    vEntry.Native := vInstrument.NativeSymbol;
    vEntry.Stream := vStream;
    vEntry.Interval := aInterval;
    vEntry.Resolution := vResolution;
    vEntry.Sent := False;
    // ... a book subscribe brings its own snapshot
    if DoCanWrite then
    begin
      DoSendStream(vEntry, True);
      vEntry.Sent := True;
    end;
    FStreams.Add(vKey, vEntry);
  end;
end;

procedure TsgcTraderBroker_Deribit.DoUnsubscribe(const aSymbol: string;
aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vInstrument: TsgcTraderInstrument;
  vStream: TsgcTraderStream;
  vEntry: TStreamEntry;
  vKey: string;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) then
    Exit;
  for vStream := Low(TsgcTraderStream) to High(TsgcTraderStream) do
  begin
    if not(vStream in aStreams) then
      Continue;
    vKey := DoStreamKey(vStream, vInstrument.NativeSymbol,
      sgcTraderDeribitResolution(aInterval));
    if not FStreams.TryGetValue(vKey, vEntry) then
      Continue;
    FStreams.Remove(vKey);
    if vStream = stTrades then
      FLastTradeSeqs.Remove(vInstrument.NativeSymbol);
    if vEntry.Sent and DoCanWrite then
      DoSendStream(vEntry, False);
  end;
end;

procedure TsgcTraderBroker_Deribit.DoResyncBook(const aSymbol: string);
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
  if not FStreams.TryGetValue(DoStreamKey(stBook, vInstrument.NativeSymbol, ''),
    vEntry) or not vEntry.Sent or not DoCanWrite then
    Exit;
  // ... the venue sends a new snapshot after a new subscribe
  DoSendStream(vEntry, False);
  DoSendStream(vEntry, True);
end;

function TsgcTraderBroker_Deribit.DoSequencePolicy(const aSymbol: string)
  : TsgcTraderBookSeqPolicy;
begin
  Result := bspDeribit;
end;

procedure TsgcTraderBroker_Deribit.DoHandleTrades(const aRaw: string;
const aMarket: TsgcTraderDeribitMarket);
var
  vTrades: TArray<TsgcTraderTrade>;
  vSeqs: TArray<Int64>;
  vLast: Int64;
  i: Integer;
begin
  if not sgcTraderDeribitParseTrades(aRaw, aMarket, vTrades, vSeqs) then
  begin
    ReportMessage(bekError, aMarket.Symbol, 'Deribit: malformed trade ' +
      Copy(aRaw, 1, 200));
    Exit;
  end;
  if not FLastTradeSeqs.TryGetValue(aMarket.Native, vLast) then
    vLast := 0;
  for i := 0 to High(vTrades) do
  begin
    // ... a trade_seq already applied (a resubscribe) is dropped
    if (vSeqs[i] > 0) and (vSeqs[i] <= vLast) then
      Continue;
    if vSeqs[i] > vLast then
      vLast := vSeqs[i];
    ApplyTrade(vTrades[i]);
  end;
  FLastTradeSeqs.AddOrSetValue(aMarket.Native, vLast);
  if Length(vTrades) > 0 then
    NotifyPublicMessage(vTrades[High(vTrades)].Time);
end;

procedure TsgcTraderBroker_Deribit.DoHandleSubscription(const aRaw: string;
const aRoute: TsgcTraderDeribitRoute);
var
  vMarket: TsgcTraderDeribitMarket;
  vTicker: TsgcTraderTicker;
  vFunding: TsgcTraderFunding;
  vHasFunding: Boolean;
  vCandle: TsgcTraderCandle;
  vEntry: TStreamEntry;
begin
  if not FMarkets.TryGetValue(aRoute.Instrument, vMarket) then
    Exit;
  case aRoute.Channel of
    dchBook:
      if sgcTraderDeribitParseBook(aRaw, vMarket, FBook) then
      begin
        NotifyPublicMessage(FBook.Time);
        ApplyBookDelta(vMarket.Symbol,
          Slice(PsgcTraderDeribitLevels(FBook.Bids)^, FBook.BidCount),
          Slice(PsgcTraderDeribitLevels(FBook.Asks)^, FBook.AskCount),
          FBook.SeqInfo);
      end
      else
        ReportMessage(bekError, vMarket.Symbol, 'Deribit: malformed book ' +
          Copy(aRaw, 1, 200));
    dchTrades:
      DoHandleTrades(aRaw, vMarket);
    dchTicker:
      begin
        if not TryGetTicker(vMarket.Symbol, vTicker) then
          vTicker := Default (TsgcTraderTicker);
        if sgcTraderDeribitParseTicker(aRaw, vMarket, vTicker, vFunding,
          vHasFunding) then
        begin
          NotifyPublicMessage(vTicker.Time);
          ApplyTicker(vTicker);
          if vHasFunding then
            ApplyFunding(vFunding);
        end
        else
          ReportMessage(bekError, vMarket.Symbol, 'Deribit: malformed ticker ' +
            Copy(aRaw, 1, 200));
      end;
    dchChart:
      if FStreams.TryGetValue(DoStreamKey(stCandles, vMarket.Native,
        aRoute.Resolution), vEntry) then
      begin
        if sgcTraderDeribitParseCandle(aRaw, vCandle) then
        begin
          NotifyPublicMessage(0);
          ApplyCandle(vMarket.Symbol, vEntry.Interval, vCandle);
        end
        else
          ReportMessage(bekError, vMarket.Symbol, 'Deribit: malformed candle ' +
            Copy(aRaw, 1, 200));
      end;
  end;
end;

procedure TsgcTraderBroker_Deribit.DoHandlePublic(const aRaw: string);
var
  vRoute: TsgcTraderDeribitRoute;
begin
  if not sgcTraderDeribitRoute(aRaw, vRoute) then
  begin
    ReportMessage(bekError, '', 'Deribit: malformed message ' +
      Copy(aRaw, 1, 200));
    Exit;
  end;
  case vRoute.Kind of
    dmkSubscription:
      DoHandleSubscription(aRaw, vRoute);
    // ... the component answers every test_request with public/test
    // ... (IsInternalMessage), a second answer here doubled the traffic
    dmkTestRequest, dmkHeartbeat, dmkResult:
      NotifyPublicMessage(0);
    dmkError:
      ReportMessage(bekError, '', 'Deribit refused request ' +
        IntToStr(vRoute.Id) + ': ' + vRoute.Error);
  end;
end;

procedure TsgcTraderBroker_Deribit.DoHandleConn(const aRaw: string);
begin
  if aRaw = CS_SGCTRADER_DERIBIT_CONN_UP then
  begin
    if not FUp then
    begin
      FUp := True;
      NotifyPublicConnected;
      DoSendAll;
    end;
  end
  else if aRaw = CS_SGCTRADER_DERIBIT_CONN_DOWN then
  begin
    // ... a new connection holds nothing: its streams are sent again
    DoMarkUnsent;
    if FUp then
    begin
      FUp := False;
      NotifyPublicDisconnected;
    end;
  end
  else if StartsStr(CS_SGCTRADER_DERIBIT_CONN_CLOSED, aRaw) then
    sgcTraderLog.Info('Deribit', 'the venue closed the connection, ' +
      Copy(aRaw, Length(CS_SGCTRADER_DERIBIT_CONN_CLOSED) + 1, MaxInt))
  else if StartsStr(CS_SGCTRADER_DERIBIT_CONN_ERROR, aRaw) then
    ReportMessage(bekError, '', 'Deribit: ' + Copy(aRaw,
      Length(CS_SGCTRADER_DERIBIT_CONN_ERROR) + 1, MaxInt));
end;

procedure TsgcTraderBroker_Deribit.DoHandleMessage(const aChannel, aRaw: string;
aRecvMs: Int64);
begin
  if aChannel = CS_SGCTRADER_DERIBIT_CH_PUBLIC then
    DoHandlePublic(aRaw)
  else if aChannel = CS_SGCTRADER_DERIBIT_CH_PUBLIC_CONN then
    DoHandleConn(aRaw)
  else if aChannel = CS_SGCTRADER_DERIBIT_CH_PRIVATE then
    DoHandlePrivate(aRaw)
  else if aChannel = CS_SGCTRADER_DERIBIT_CH_PRIVATE_CONN then
    DoHandlePrivateConn(aRaw);
end;

function TsgcTraderBroker_Deribit.DoCreateRestClient: TObject;
var
  vClient: TsgcHTTP_API_Deribit;
begin
  vClient := TsgcHTTP_API_Deribit.Create(nil);
  try
    // SChannel as the WebSocket client: the app ships no OpenSSL libraries
    vClient.TLSOptions.IOHandler := iohSChannel;
    sgcTraderSetRestTimeouts(vClient);
    vClient.DeribitOptions.TestNet := FTestNet;
  except
    vClient.Free;
    raise;
  end;
  Result := vClient;
end;

procedure TsgcTraderBroker_Deribit.DoApplyInstruments
  (const aLists: array of TsgcTraderDeribitInstruments);
var
  vList: TArray<TsgcTraderInstrument>;
  vMarket: TsgcTraderDeribitMarket;
  vSkipped, i, j: Integer;
begin
  FMarkets.Clear;
  vList := nil;
  vSkipped := 0;
  for j := 0 to High(aLists) do
  begin
    Inc(vSkipped, aLists[j].Skipped);
    for i := 0 to High(aLists[j].Items) do
      if vMarket.Init(aLists[j].Items[i]) then
      begin
        FMarkets.AddOrSetValue(vMarket.Native, vMarket);
        vList := vList + [aLists[j].Items[i].Instrument];
      end
      else
        Inc(vSkipped);
  end;
  if vSkipped > 0 then
    sgcTraderLog.Info('Deribit', IntToStr(vSkipped) +
      ' instruments skipped (inverse, dated futures, options or not open)');
  ApplyInstruments(vList);
end;

procedure TsgcTraderBroker_Deribit.DoLoadInstruments;
begin
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight, DoWeight, DoWeight],
    procedure(aClient: TObject)
    var
      vSend, vRecv, vServer: Int64;
      vPerps, vSpot: TsgcTraderDeribitInstruments;
    begin
      vSend := Clock.LocalNow;
      vServer := sgcTraderDeribitParseServerTime(DoFetch(aClient,
        'GET ' + CS_PATH_TIME, function(aRest: TsgcHTTP_API_Deribit): string
        begin
          Result := aRest.GetTime;
        end));
      vRecv := Clock.LocalNow;
      NotifyServerTime(vSend, vServer, vRecv);
      vPerps := sgcTraderDeribitParseInstruments(DoFetch(aClient,
        'GET ' + CS_PATH_INSTRUMENTS + '?currency=USDC&kind=future',
        function(aRest: TsgcHTTP_API_Deribit): string
        begin
          Result := aRest.GetInstruments('USDC', 'future');
        end), BrokerId);
      vSpot := sgcTraderDeribitParseInstruments(DoFetch(aClient,
        'GET ' + CS_PATH_INSTRUMENTS + '?currency=any&kind=spot',
        function(aRest: TsgcHTTP_API_Deribit): string
        begin
          Result := aRest.GetInstruments('any', 'spot');
        end), BrokerId);
      PostCommand(procedure
        begin
          DoApplyInstruments([vPerps, vSpot]);
        end);
    end, DoRestError('Load instruments', '')));
end;

procedure TsgcTraderBroker_Deribit.DoRequestCandles(const aSymbol: string;
aInterval: TsgcTraderInterval; aEndTime: Int64; aCount: Integer);
var
  vInstrument: TsgcTraderInstrument;
  vSymbol, vNative, vResolution, vKey: string;
  vCount: Integer;
  vIntervalMs: Int64;
begin
  if aCount <= 0 then
    Exit;
  vResolution := sgcTraderDeribitResolution(aInterval);
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) or
    not FMarkets.ContainsKey(vInstrument.NativeSymbol) or (vResolution = '')
  then
  begin
    ReportMessage(bekError, aSymbol, 'Candles: unknown instrument or interval');
    Exit;
  end;
  vCount := aCount;
  if vCount > CS_SGCTRADER_DERIBIT_CHART_MAX then
    vCount := CS_SGCTRADER_DERIBIT_CHART_MAX;
  vSymbol := aSymbol;
  vNative := vInstrument.NativeSymbol;
  vIntervalMs := sgcTraderIntervalMs(aInterval);
  // ... the key names the page: its end time, or now for the latest bars
  vKey := 'GET chart ' + vNative + ' ' + vResolution + ' ';
  if aEndTime > 0 then
    vKey := vKey + IntToStr(aEndTime)
  else
    vKey := vKey + 'now';
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vAll, vCandles: TArray<TsgcTraderCandle>;
      vNow, vTo, vFrom: Int64;
      vNoData: Boolean;
      i: Integer;
    begin
      vNow := Clock.ServerNow;
      if aEndTime > 0 then
        vTo := aEndTime
      else
        vTo := vNow;
      vFrom := vTo - Int64(vCount) * vIntervalMs;
      if vFrom < 0 then
        vFrom := 0;
      vAll := sgcTraderDeribitParseChart(DoFetch(aClient, vKey,
        function(aRest: TsgcHTTP_API_Deribit): string
        begin
          Result := aRest.GetTradingViewChartData(vNative, vFrom, vTo,
            vResolution);
        end), vIntervalMs, vNow, vNoData);
      // ... paging back: the bars at or before aEndTime
      vCandles := nil;
      for i := 0 to High(vAll) do
        if (aEndTime <= 0) or (vAll[i].OpenTime <= aEndTime) then
          vCandles := vCandles + [vAll[i]];
      if Length(vCandles) > vCount then
        vCandles := Copy(vCandles, Length(vCandles) - vCount, vCount);
      if Length(vCandles) = 0 then
      begin
        ReportMessage(bekInfo, vSymbol, CS_SGCTRADER_DERIBIT_NO_HISTORY);
        Exit;
      end;
      PostCommand(procedure
        begin
          ApplyCandleHistory(vSymbol, aInterval, vCandles);
        end);
    end, DoRestError('Candles', aSymbol)));
end;

{ --- private half --- }

procedure TsgcTraderBroker_Deribit.SetCredentials(const aApiKey,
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

function TsgcTraderBroker_Deribit.SupportedOrderKinds: TsgcTraderOrderKinds;
begin
  // ... limit (gtc, ioc, fok), post only limit and market
  Result := [tokMarket, tokLimit, tokLimitMaker];
end;

function TsgcTraderBroker_Deribit.DoFetchPrivate(aClient: TObject;
const aKey: string; const aCall: TFunc<TsgcHTTP_API_Deribit, string>): string;
var
  vApi: TsgcHTTP_API_Deribit;
  vKey, vSecret: string;
begin
  // ... a replay answers from fixtures: its client is no API component
  if aClient is TsgcHTTP_API_Deribit then
  begin
    FCredLock.Enter;
    try
      vKey := FApiKey;
      vSecret := FApiSecret;
    finally
      FCredLock.Leave;
    end;
    vApi := TsgcHTTP_API_Deribit(aClient);
    // ... the client keeps its token while the keys do not change
    if vApi.DeribitOptions.GrantType <> dgtClientSignature then
      vApi.DeribitOptions.GrantType := dgtClientSignature;
    if vApi.DeribitOptions.ApiKey <> vKey then
      vApi.DeribitOptions.ApiKey := vKey;
    if vApi.DeribitOptions.ApiSecret <> vSecret then
      vApi.DeribitOptions.ApiSecret := vSecret;
  end;
  Result := DoFetch(aClient, aKey, aCall);
end;

procedure TsgcTraderBroker_Deribit.DoRetirePrivate;
var
  vSink: TSink;
begin
  vSink := FPriv;
  if vSink = nil then
    Exit;
  FPriv := nil;
  // ... every later event of it is stale
  TInterlocked.Increment(FPrivGen);
  vSink.FClient.WatchDog.Enabled := False;
  vSink.DoStop;
  FRetired.Add(vSink, vSink.DoStopped);
end;

function TsgcTraderBroker_Deribit.DoCanTrade: Boolean;
begin
  Result := FPrivReady and (FPriv <> nil);
end;

procedure TsgcTraderBroker_Deribit.DoTrack(aRequestId: Integer;
const aKind: string; const aIds: array of string);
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
  FReqs.AddOrSetValue(aRequestId, vText);
end;

procedure TsgcTraderBroker_Deribit.DoSubscribePrivate;
var
  vChannels: string;
  i: Integer;
begin
  vChannels := '';
  for i := Low(CS_SGCTRADER_DERIBIT_PRIVATE_CHANNELS)
    to High(CS_SGCTRADER_DERIBIT_PRIVATE_CHANNELS) do
  begin
    if vChannels <> '' then
      vChannels := vChannels + ',';
    vChannels := vChannels + sgcTraderDeribitQuote
      (CS_SGCTRADER_DERIBIT_PRIVATE_CHANNELS[i]);
  end;
  FSubId := 0;
  // ... a replay has no client: the answer is known by its channels
  if FPriv <> nil then
    FSubId := FPriv.FWS.SendRequest('private/subscribe',
      '{"channels":[' + vChannels + ']}');
end;

function TsgcTraderBroker_Deribit.DoMapOrder(const aRow
  : TsgcTraderDeribitOrderRow; out aOrder: TsgcTraderOrder): Boolean;
var
  vMarket: TsgcTraderDeribitMarket;
  vKnown: TsgcTraderOrder;
begin
  // ... inverse, dated and option instruments are not in v1.1
  Result := FMarkets.TryGetValue(aRow.Instrument, vMarket);
  if not Result then
    Exit;
  aOrder := aRow.Order;
  aOrder.Symbol := vMarket.Symbol;
  // ... an order placed without a label (outside sgcTrader): its order id
  if aOrder.ClientOrderId = '' then
    if Orders.TryGetByExchangeId(aOrder.ExchangeOrderId, vKnown) then
      aOrder.ClientOrderId := vKnown.ClientOrderId
    else
      aOrder.ClientOrderId := aOrder.ExchangeOrderId;
end;

procedure TsgcTraderBroker_Deribit.DoApplyOrderRow
  (const aRow: TsgcTraderDeribitOrderRow);
var
  vOrder: TsgcTraderOrder;
begin
  if DoMapOrder(aRow, vOrder) then
    ApplyOrderUpdate(vOrder);
end;

procedure TsgcTraderBroker_Deribit.DoApplyFills(const aRows
  : TArray<TsgcTraderDeribitFillRow>);
var
  vMarket: TsgcTraderDeribitMarket;
  vKnown: TsgcTraderOrder;
  vFill: TsgcTraderFill;
  i: Integer;
begin
  for i := 0 to High(aRows) do
  begin
    if not FMarkets.TryGetValue(aRows[i].Instrument, vMarket) then
      Continue;
    vFill := aRows[i].Fill;
    // ... a trade is applied once, from the order answer or user.trades
    if FFillIds.ContainsKey(vFill.TradeId) then
      Continue;
    FFillIds.Add(vFill.TradeId, True);
    vFill.Symbol := vMarket.Symbol;
    if vFill.ClientOrderId = '' then
      if Orders.TryGetByExchangeId(vFill.ExchangeOrderId, vKnown) then
        vFill.ClientOrderId := vKnown.ClientOrderId
      else
        vFill.ClientOrderId := vFill.ExchangeOrderId;
    ApplyFill(vFill);
  end;
end;

procedure TsgcTraderBroker_Deribit.DoHandleSubscribed(const aAnswer
  : TsgcTraderDeribitAnswer);
var
  vFound, i, j: Integer;
begin
  if FPrivReady or not FAuthed then
    Exit;
  vFound := 0;
  for i := Low(CS_SGCTRADER_DERIBIT_PRIVATE_CHANNELS)
    to High(CS_SGCTRADER_DERIBIT_PRIVATE_CHANNELS) do
    for j := 0 to High(aAnswer.Channels) do
      if aAnswer.Channels[j] = CS_SGCTRADER_DERIBIT_PRIVATE_CHANNELS[i] then
      begin
        Inc(vFound);
        Break;
      end;
  if vFound = 0 then
    Exit;
  if vFound < Length(CS_SGCTRADER_DERIBIT_PRIVATE_CHANNELS) then
  begin
    // ... the answer lists only the channels the venue subscribed
    NotifyAuthFailed('Deribit subscribed ' + IntToStr(vFound) + ' of the ' +
      IntToStr(Length(CS_SGCTRADER_DERIBIT_PRIVATE_CHANNELS)) +
      ' private channels');
    Exit;
  end;
  // ... the base reconciles before trading is allowed
  FPrivReady := True;
  NotifyPrivateReady;
end;

procedure TsgcTraderBroker_Deribit.DoHandleAnswer(const aAnswer
  : TsgcTraderDeribitAnswer);
var
  vTrack, vKind, vId: string;
  vIds: TArray<string>;
  vTime: Int64;
  i: Integer;
begin
  if FReqs.TryGetValue(aAnswer.Id, vTrack) then
    FReqs.Remove(aAnswer.Id)
  else
    vTrack := '';
  if vTrack = '' then
  begin
    if aAnswer.IsAuth then
    begin
      // ... a token refresh of the library answers the same way
      if FAuthed or not FPrivUp then
        Exit;
      FAuthed := True;
      NotifyAuthenticated;
      DoSubscribePrivate;
    end
    else if Length(aAnswer.Channels) > 0 then
      DoHandleSubscribed(aAnswer)
    else if not aAnswer.Success then
    begin
      if not FAuthed then
        NotifyAuthFailed('Deribit refused the authentication: ' + aAnswer.Error)
      else if not FPrivReady or ((FSubId <> 0) and (aAnswer.Id = FSubId)) then
        NotifyAuthFailed('Deribit refused the private subscribe: ' +
          aAnswer.Error)
      else
        ReportMessage(bekError, '', 'Deribit refused request ' +
          IntToStr(aAnswer.Id) + ': ' + aAnswer.Error);
    end;
    Exit;
  end;
  vKind := Copy(vTrack, 1, 1);
  vIds := Copy(vTrack, 3, MaxInt).Split([',']);
  vId := '';
  if Length(vIds) > 0 then
    vId := vIds[0];
  if vKind = 'a' then
  begin
    if not aAnswer.Success then
    begin
      ApplyOrderReject(vId, 'Deribit: ' + aAnswer.Error);
      Exit;
    end;
    if aAnswer.HasOrder then
    begin
      vTime := aAnswer.Order.Order.CreateTime;
      if vTime <= 0 then
        vTime := Clock.ServerNow;
      ApplyOrderAck(vId, aAnswer.Order.Order.ExchangeOrderId, vTime);
      DoApplyOrderRow(aAnswer.Order);
    end;
    DoApplyFills(aAnswer.Fills);
  end
  else if vKind = 'm' then
  begin
    if aAnswer.Success then
    begin
      // ... a native edit: the order id and the label stay
      if aAnswer.HasOrder then
        DoApplyOrderRow(aAnswer.Order);
      DoApplyFills(aAnswer.Fills);
    end
    else
      ReportMessage(bekError, '', 'Amend ' + vId + ': ' + aAnswer.Error);
  end
  else if vKind = 'c' then
  begin
    if aAnswer.Success then
    begin
      if aAnswer.HasOrder then
        DoApplyOrderRow(aAnswer.Order)
        // ... cancel_by_label answers the number of canceled orders
      else if aAnswer.HasCount and (aAnswer.Count = 0) then
        DoCancelUnknown(vId, 'no open order with this label');
    end
    else if (aAnswer.ErrorCode = CS_SGCTRADER_DERIBIT_ERR_NOT_OPEN) or
      (aAnswer.ErrorCode = CS_SGCTRADER_DERIBIT_ERR_NOT_FOUND) then
      DoCancelUnknown(vId, aAnswer.Error)
    else
      ApplyCancelReject(vId, 'Deribit: ' + aAnswer.Error);
  end
  else if vKind = 'x' then
  begin
    if aAnswer.Success then
      ReportMessage(bekInfo, '', 'Cancel all: Deribit canceled ' +
        IntToStr(aAnswer.Count) + ' orders, waiting for their final status')
    else
      for i := 0 to High(vIds) do
        if vIds[i] <> '' then
          ApplyCancelReject(vIds[i], 'Deribit: ' + aAnswer.Error);
  end;
end;

procedure TsgcTraderBroker_Deribit.DoHandlePrivateData(const aRaw: string;
const aRoute: TsgcTraderDeribitRoute);
var
  vOrders: TArray<TsgcTraderDeribitOrderRow>;
  vFills: TArray<TsgcTraderDeribitFillRow>;
  vPositions: TArray<TsgcTraderDeribitPositionRow>;
  vBalance: TsgcTraderBalance;
  vMarket: TsgcTraderDeribitMarket;
  vPosition: TsgcTraderPosition;
  vOk: Boolean;
  i: Integer;
begin
  case aRoute.Channel of
    dchUserOrders:
      begin
        vOk := sgcTraderDeribitParseUserOrders(aRaw, vOrders);
        if vOk then
          for i := 0 to High(vOrders) do
            DoApplyOrderRow(vOrders[i]);
      end;
    dchUserTrades:
      begin
        vOk := sgcTraderDeribitParseUserTrades(aRaw, vFills);
        if vOk then
          DoApplyFills(vFills);
      end;
    dchPortfolio:
      begin
        vOk := sgcTraderDeribitParsePortfolio(aRaw, vBalance);
        if vOk then
          ApplyBalance(vBalance);
      end;
    dchChanges:
      begin
        // ... its orders and trades also come on user.orders and user.trades
        vOk := sgcTraderDeribitParseChanges(aRaw, vPositions);
        if vOk then
          for i := 0 to High(vPositions) do
            if FMarkets.TryGetValue(vPositions[i].Instrument, vMarket) then
            begin
              vPosition := vPositions[i].Position;
              vPosition.Symbol := vMarket.Symbol;
              ApplyPosition(vPosition);
            end;
      end;
  else
    vOk := True;
  end;
  if not vOk then
    ReportMessage(bekError, '', 'Deribit: malformed private message ' +
      Copy(aRaw, 1, 200));
end;

procedure TsgcTraderBroker_Deribit.DoHandlePrivate(const aRaw: string);
var
  vRoute: TsgcTraderDeribitRoute;
  vAnswer: TsgcTraderDeribitAnswer;
begin
  if not sgcTraderDeribitRoute(aRaw, vRoute) then
  begin
    ReportMessage(bekError, '', 'Deribit: malformed private message ' +
      Copy(aRaw, 1, 200));
    Exit;
  end;
  case vRoute.Kind of
    dmkSubscription:
      DoHandlePrivateData(aRaw, vRoute);
    dmkTestRequest:
      begin
        // ... answered by the component (IsInternalMessage), as on the
        // ... public connection
      end;
    dmkResult, dmkError:
      if sgcTraderDeribitParseAnswer(aRaw, vAnswer) then
        DoHandleAnswer(vAnswer)
      else
        ReportMessage(bekError, '', 'Deribit: malformed answer ' +
          Copy(aRaw, 1, 200));
  end;
end;

procedure TsgcTraderBroker_Deribit.DoHandlePrivateConn(const aRaw: string);
begin
  if aRaw = CS_SGCTRADER_DERIBIT_CONN_UP then
  begin
    if FPrivUp then
      Exit;
    FPrivUp := True;
    FAuthed := False;
    FPrivReady := False;
    FSubId := 0;
    // ... the component sends public/auth (client_signature) on connect
    NotifyPrivateConnected;
  end
  else if aRaw = CS_SGCTRADER_DERIBIT_CONN_DOWN then
  begin
    // ... the answers of the requests in flight are lost: those orders are
    // ... read by label after the order timeout
    FReqs.Clear;
    if FPrivUp then
    begin
      FPrivUp := False;
      FAuthed := False;
      FPrivReady := False;
      NotifyPrivateDisconnected;
    end;
  end
  else if StartsStr(CS_SGCTRADER_DERIBIT_CONN_CLOSED, aRaw) then
    sgcTraderLog.Info('Deribit', 'the venue closed the private connection, ' +
      Copy(aRaw, Length(CS_SGCTRADER_DERIBIT_CONN_CLOSED) + 1, MaxInt))
  else if StartsStr(CS_SGCTRADER_DERIBIT_CONN_ERROR, aRaw) then
    ReportMessage(bekError, '', 'Deribit private: ' + Copy(aRaw,
      Length(CS_SGCTRADER_DERIBIT_CONN_ERROR) + 1, MaxInt));
end;

procedure TsgcTraderBroker_Deribit.DoConnectPrivate;
begin
  // ... a replay pushes the conn items itself
  if Offline then
    Exit;
  if FPriv = nil then
    FPriv := DoCreateSink(True);
  // ... returns at once: every outcome comes back as a privconn item
  FPriv.DoStart;
end;

procedure TsgcTraderBroker_Deribit.DoReconcile(aGeneration: Integer);
var
  vCoins: TArray<string>;
  vCosts: TArray<TsgcTraderRateCost>;
  i: Integer;
begin
  vCoins := sgcTraderDeribitAccountCurrencies(FMarkets.Keys.ToArray);
  vCosts := [DoWeight, DoWeight];
  for i := 0 to High(vCoins) do
    vCosts := vCosts + [DoWeight];
  EnqueueRest(TsgcTraderRestJob.Create(vCosts, procedure(aClient: TObject)
    var
      vOrders: TArray<TsgcTraderDeribitOrderRow>;
      vPositions: TArray<TsgcTraderDeribitPositionRow>;
      vBalances: TArray<TsgcTraderBalance>;
      vCoin: string;
      vMissing, k: Integer;
    begin
      vOrders := sgcTraderDeribitParseRestOrders(DoFetchPrivate(aClient,
        'GET ' + CS_PATH_OPEN_ORDERS + '?currency=any',
        function(aApi: TsgcHTTP_API_Deribit): string
        begin
          Result := aApi.GetOpenOrders('any');
        end));
      vPositions := sgcTraderDeribitParseRestPositions(DoFetchPrivate(aClient,
        'GET ' + CS_PATH_POSITIONS + '?currency=USDC&kind=future',
        function(aApi: TsgcHTTP_API_Deribit): string
        begin
          Result := aApi.GetPositions('USDC', 'future');
        end));
      vBalances := nil;
      vMissing := 0;
      for k := 0 to High(vCoins) do
      begin
        vCoin := vCoins[k];
        try
          vBalances := vBalances + [sgcTraderDeribitParseRestAccount
            (DoFetchPrivate(aClient, 'GET ' + CS_PATH_ACCOUNT + '?currency=' +
            vCoin, function(aApi: TsgcHTTP_API_Deribit): string
            begin
              Result := aApi.GetAccountSummary(vCoin);
            end))];
        except
          // ... a spot coin that is no account currency is skipped, never USDC
          on E: EsgcTraderBrokerHttp do
            if (vCoin = 'USDC') or (E.Status <> 400) then
              raise
            else
              Inc(vMissing);
        end;
      end;
      PostCommand(procedure
        var
          vList: TArray<TsgcTraderOrder>;
          vPos: TArray<TsgcTraderPosition>;
          vOrder: TsgcTraderOrder;
          vMarket: TsgcTraderDeribitMarket;
          vPosition: TsgcTraderPosition;
          vSkipped, j: Integer;
        begin
          vList := nil;
          vPos := nil;
          vSkipped := 0;
          for j := 0 to High(vOrders) do
            if DoMapOrder(vOrders[j], vOrder) then
              vList := vList + [vOrder]
            else
              Inc(vSkipped);
          for j := 0 to High(vPositions) do
            if FMarkets.TryGetValue(vPositions[j].Instrument, vMarket) then
            begin
              vPosition := vPositions[j].Position;
              vPosition.Symbol := vMarket.Symbol;
              vPos := vPos + [vPosition];
            end
            else
              Inc(vSkipped);
          if vSkipped > 0 then
            sgcTraderLog.Info('Deribit', IntToStr(vSkipped) +
              ' open orders or positions outside v1.1 skipped');
          if vMissing > 0 then
            sgcTraderLog.Info('Deribit', IntToStr(vMissing) +
              ' spot coins without an account summary skipped');
          CompleteReconcile(aGeneration, True, vList, vPos, vBalances);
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

procedure TsgcTraderBroker_Deribit.DoSendOrder(const aOrder: TsgcTraderOrder);
var
  vInstrument: TsgcTraderInstrument;
  vMarket: TsgcTraderDeribitMarket;
  vMethod, vParams, vError: string;
begin
  // ... raises for an order the venue cannot place: the base rejects it
  if not Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) or
    not FMarkets.TryGetValue(vInstrument.NativeSymbol, vMarket) then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aOrder.Symbol);
  if not sgcTraderDeribitOrderParams(aOrder, vMarket, vMethod, vParams, vError)
  then
    raise EsgcTraderBroker.Create(vError);
  if not DoCanTrade then
    raise EsgcTraderBroker.Create(CS_SGCTRADER_DERIBIT_NOT_READY);
  DoTrack(FPriv.FWS.SendRequest(vMethod, vParams), 'a', [aOrder.ClientOrderId]);
end;

procedure TsgcTraderBroker_Deribit.DoSendAmend(const aOrder: TsgcTraderOrder;
const aNewPrice, aNewQty: TsgcTraderDecimal);
var
  vInstrument: TsgcTraderInstrument;
  vPrice, vQty: TsgcTraderDecimal;
  vNative, vMethod, vParams: string;
begin
  if not DoCanTrade then
    raise EsgcTraderBroker.Create(CS_SGCTRADER_DERIBIT_NOT_READY);
  vPrice := aOrder.Price;
  vQty := aOrder.Qty;
  if aNewPrice.Sign > 0 then
    vPrice := aNewPrice;
  if aNewQty.Sign > 0 then
    vQty := aNewQty;
  if (vPrice = aOrder.Price) and (vQty = aOrder.Qty) then
    raise EsgcTraderBroker.Create('Amend ' + aOrder.ClientOrderId +
      ': nothing to change');
  vNative := '';
  if Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) then
    vNative := vInstrument.NativeSymbol;
  // ... a native edit: the order id, the label and (size decrease only)
  // ... the queue priority stay
  sgcTraderDeribitEditParams(aOrder, vNative, vPrice, vQty, vMethod, vParams);
  DoTrack(FPriv.FWS.SendRequest(vMethod, vParams), 'm', [aOrder.ClientOrderId]);
end;

procedure TsgcTraderBroker_Deribit.DoSendCancel(const aOrder: TsgcTraderOrder);
var
  vInstrument: TsgcTraderInstrument;
  vMarket: TsgcTraderDeribitMarket;
  vId, vMethod, vParams: string;
begin
  vId := aOrder.ClientOrderId;
  if not DoCanTrade then
  begin
    PostCommand(procedure
      begin
        ApplyCancelReject(vId, CS_SGCTRADER_DERIBIT_NOT_READY);
      end);
    Exit;
  end;
  if aOrder.ExchangeOrderId <> '' then
  begin
    vMethod := 'private/cancel';
    vParams := '{"order_id":' + sgcTraderDeribitQuote
      (aOrder.ExchangeOrderId) + '}';
  end
  else
  begin
    // ... not acknowledged yet: by its label, unique per order
    vMethod := 'private/cancel_by_label';
    vParams := '{"label":' + sgcTraderDeribitQuote(vId);
    if Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) and
      FMarkets.TryGetValue(vInstrument.NativeSymbol, vMarket) then
      vParams := vParams + ',"currency":' + sgcTraderDeribitQuote
        (sgcTraderDeribitLabelCurrency(vMarket));
    vParams := vParams + '}';
  end;
  DoTrack(FPriv.FWS.SendRequest(vMethod, vParams), 'c', [vId]);
end;

function TsgcTraderBroker_Deribit.DoSendCancelAll(const aSymbol: string;
const aOrders: TArray<TsgcTraderOrder>): Boolean;
var
  vInstrument: TsgcTraderInstrument;
  vIds: TArray<string>;
  vRequest, i: Integer;
begin
  Result := DoCanTrade;
  if not Result then
    Exit;
  vIds := nil;
  for i := 0 to High(aOrders) do
    vIds := vIds + [aOrders[i].ClientOrderId];
  if aSymbol = '' then
    // ... every open order of the account
    vRequest := FPriv.FWS.SendRequest('private/cancel_all')
  else
  begin
    if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) then
      Exit(False);
    vRequest := FPriv.FWS.SendRequest('private/cancel_all_by_instrument',
      '{"instrument_name":' + sgcTraderDeribitQuote
      (vInstrument.NativeSymbol) + '}');
  end;
  // ... user.orders reports every final status
  DoTrack(vRequest, 'x', vIds);
end;

procedure TsgcTraderBroker_Deribit.DoQueryOrder(const aOrder: TsgcTraderOrder);
begin
  DoQueryByLabel(aOrder, False);
end;

procedure TsgcTraderBroker_Deribit.DoCancelUnknown(const aClientOrderId,
  aReason: string);
var
  vOrder: TsgcTraderOrder;
  vText: string;
begin
  // Deribit does not know the order as open: it was filled or canceled
  // before the cancel arrived. The order is read by label, the cancel is
  // never sent again.
  if not Orders.TryGetByClientId(aClientOrderId, vOrder) then
    Exit;
  vText := 'Cancel ' + aClientOrderId + ' rejected: ' + aReason;
  sgcTraderLog.Warn('Deribit', vText);
  ReportMessage(bekInfo, vOrder.Symbol, vText);
  // ... back to the open status without a message, the query sets the final
  ApplyCancelReject(aClientOrderId, '');
  DoQueryByLabel(vOrder, True);
end;

procedure TsgcTraderBroker_Deribit.DoCancelNotFound(const aClientOrderId,
  aSymbol: string);
var
  vOrder: TsgcTraderOrder;
begin
  // ... final so long ago that Deribit no longer lists it
  if not Orders.TryGetByClientId(aClientOrderId, vOrder) or
    (vOrder.Status in [tosFilled, tosCanceled, tosRejected, tosExpired]) then
    Exit;
  vOrder.Status := tosCanceled;
  ApplyOrderUpdate(vOrder);
  ReportMessage(bekInfo, aSymbol, 'cancel: ' + aClientOrderId +
    ' already final (not found)');
end;

procedure TsgcTraderBroker_Deribit.DoQueryByLabel(const aOrder: TsgcTraderOrder;
aAfterCancel: Boolean);
var
  vInstrument: TsgcTraderInstrument;
  vMarket: TsgcTraderDeribitMarket;
  vAfter, vById: Boolean;
  vId, vOrderId, vSymbol, vCurrency, vKey: string;
begin
  vAfter := aAfterCancel;
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  vOrderId := aOrder.ExchangeOrderId;
  // ... an order placed without a label is read by its order id
  vById := (vOrderId <> '') and (vOrderId = vId);
  vCurrency := 'any';
  if Instruments.TryGet(BrokerId, vSymbol, vInstrument) and
    FMarkets.TryGetValue(vInstrument.NativeSymbol, vMarket) then
    vCurrency := sgcTraderDeribitLabelCurrency(vMarket);
  if vById then
    vKey := 'GET ' + CS_PATH_ORDER_STATE + '?order_id=' + vOrderId
  else
    vKey := 'GET ' + CS_PATH_BY_LABEL + '?currency=' + vCurrency +
      '&label=' + vId;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vRows: TArray<TsgcTraderDeribitOrderRow>;
      vRow: TsgcTraderDeribitOrderRow;
      vFound: Boolean;
      k: Integer;
    begin
      try
        vRows := sgcTraderDeribitParseRestOrders(DoFetchPrivate(aClient, vKey,
          function(aApi: TsgcHTTP_API_Deribit): string
          begin
            if vById then
              Result := aApi.GetOrderState(vOrderId)
            else
              Result := aApi.GetOrderStateByLabel(vCurrency, vId);
          end));
      except
        // ... get_order_state answers an error for an id it does not know
        on E: EsgcTraderBrokerHttp do
          if vById and (Pos('order_not_found', E.Body) > 0) then
            vRows := nil
          else
            raise;
        on E: EsgcTraderDeribitVenue do
          if vById and (Pos('order_not_found', E.Message) > 0) then
            vRows := nil
          else
            raise;
      end;
      // ... the label is unique per sgcTrader order: the latest update wins
      vFound := False;
      vRow := Default (TsgcTraderDeribitOrderRow);
      for k := 0 to High(vRows) do
        if (vById or (vRows[k].Order.ClientOrderId = vId)) and
          (not vFound or (vRows[k].Order.UpdateTime > vRow.Order.UpdateTime))
        then
        begin
          vRow := vRows[k];
          vFound := True;
        end;
      PostCommand(procedure
        var
          vOrder: TsgcTraderOrder;
        begin
          if not vFound or not DoMapOrder(vRow, vOrder) then
          begin
            if vAfter then
              DoCancelNotFound(vId, vSymbol)
            else
              ApplyOrderNotFound(vId, 'Not found at Deribit');
            Exit;
          end;
          ApplyOrderUpdate(vOrder);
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

function TsgcTraderBroker_Deribit.DoDropPublic: Boolean;
begin
  Result := True;
  // ... a replay has no socket: the down item its OnDisconnect pushes
  if Offline then
  begin
    DoSocketPush(CS_SGCTRADER_DERIBIT_CH_PUBLIC_CONN,
      CS_SGCTRADER_DERIBIT_CONN_DOWN, False);
    Exit;
  end;
  // ... the socket closes under the client and its WatchDog reconnects;
  // ... a connection already down is reconnecting
  if (FSink <> nil) and (FSink.FClient <> nil) then
    DoDropConnection(FSink.FClient);
end;

function TsgcTraderBroker_Deribit.DoPublicKeepAliveMs: Int64;
begin
  // ... a quiet book stays silent: the test_request of the heartbeat of
  // ... the venue reaches the engine (WebSocket pings do not)
  Result := CS_SGCTRADER_DERIBIT_HEARTBEAT_S * 1000;
end;

end.
