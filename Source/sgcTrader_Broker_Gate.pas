{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Broker_Gate;

{$I sgcVer.inc}
{ Gate adapter, public half (market data, no keys): spot and USDT settled
  perpetual futures.

  - REST (api.gateio.ws/api/v4, a TsgcHTTP_API_GateIO per REST worker, with
  GateIOOptions.SizeDecimal so futures sizes come as decimal strings):
  /spot/time (one clock sample), /spot/currency_pairs and
  /futures/usdt/contracts (instruments), /spot/candlesticks and
  /futures/usdt/candlesticks (history, paged back with from and to, at most
  1000 spot or 2000 futures bars per request).
  - WebSocket v4, two connections: spot wss://api.gateio.ws/ws/v4/ and
  futures wss://fx-ws.gateio.ws/v4/ws/usdt, each a TsgcWS_API_GateIO on a
  TsgcWebSocketClient; the futures one sends X-Gate-Size-Decimal: 1
  (GateIO.SizeDecimal). Channels obu (Order Book V2, 400 levels every
  100 ms), trades, tickers and candlesticks. Every message reaches the
  engine raw and the adapter sends every subscription again on each new
  connection (the component Resubscribe is off). Keepalive: the component
  sends the application ping (spot.ping, futures.ping) every 10 s.
  - Book: bspGate (sgcTrader_OrderBook): full = true replaces the book, an
  update must start at the last id + 1; a gap unsubscribes and subscribes
  the book again, which brings a new full snapshot (Gate WS docs, Order
  Book V2). When one connection drops while the other stays up, the books
  of the other are subscribed again once both are up, so every book comes
  back with a snapshot.
  - Funding and mark price: futures.tickers (funding_rate,
  funding_next_apply, mark_price, index_price).
  - Private half: the private channels ride on the same two connections,
  each subscribe carries the auth object (HMAC SHA512 of
  channel=..&event=..&time=..): spot.orders, spot.usertrades and
  spot.balances with the payload !all, futures.orders, futures.usertrades
  and futures.positions with the user id first (REST /account/detail).
  Ready when all six are confirmed, then the reconcile over REST (spot
  open_orders and accounts, futures open orders, positions and account).
  A futures fill or position push refreshes the positions and the futures
  account over REST (the futures.positions body was not documented in the
  pages fetched). Orders: spot PATCH and futures PUT amend natively,
  client order id in text (t- and at most 28 characters), query by the
  venue id or the text after a timeout, sizes in contracts on futures sent
  as exact strings (X-Gate-Size-Decimal: 1). One way mode only: a dual
  mode futures account refuses futures orders. }

interface

uses
  System.SysUtils, System.Classes, System.SyncObjs, System.StrUtils,
  System.Generics.Collections,
  // sgc
  sgcWebSocket_Types, sgcTCP_Classes, sgcWebSocket_Classes,
  sgcWebSocket_Classes_Indy, sgcWebSocket, sgcWebSocket_APIs, sgcHTTP_API,
  sgcHTTP_API_GateIO, sgcWebSocket_API_GateIO, sgcTrader_Decimal,
  sgcTrader_Types, sgcTrader_Instruments, sgcTrader_OrderBook,
  sgcTrader_Candles, sgcTrader_RateLimit, sgcTrader_Clock, sgcTrader_Broker,
  sgcTrader_Timeouts,
  sgcTrader_Gate_Parse;

const
  { text after the t- prefix (the private half uses it) }
  CS_SGCTRADER_GATE_CLIENT_ID_LEN = 28;
  CS_SGCTRADER_GATE_BOOK_DEPTH = 400;
  { a local limit of the public REST requests (bucket "rest"); the venue
    allows 200 per 10 s per endpoint and IP }
  CS_SGCTRADER_GATE_BUCKET_REST = 'rest';
  CS_SGCTRADER_GATE_REST_PER_WINDOW = 50;
  CS_SGCTRADER_GATE_REST_WINDOW_MS = 10000;
  CS_SGCTRADER_GATE_RECONNECT_FIRST_S = 5;
  CS_SGCTRADER_GATE_RECONNECT_MAX_S = 60;
  CS_SGCTRADER_GATE_PING_S = 10;
  { inbound channels, per connection }
  CS_SGCTRADER_GATE_CH_SPOT = 'spot';
  CS_SGCTRADER_GATE_CH_SPOT_CONN = 'spotconn';
  CS_SGCTRADER_GATE_CH_FUTURES = 'fut';
  CS_SGCTRADER_GATE_CH_FUTURES_CONN = 'futconn';
  { conn items }
  CS_SGCTRADER_GATE_CONN_UP = 'up';
  CS_SGCTRADER_GATE_CONN_DOWN = 'down';
  CS_SGCTRADER_GATE_CONN_ERROR = 'error ';
  CS_SGCTRADER_GATE_CONN_CLOSED = 'closed ';
  CS_SGCTRADER_GATE_NO_HISTORY = 'Candles: no more history';

type
  TsgcTraderBroker_Gate = class(TsgcTraderBroker)
  private type
    TStreamEntry = record
      Symbol: string;
      Native: string;
      Futures: Boolean;
      Stream: TsgcTraderStream;
      Interval: TsgcTraderInterval;
      { the connection holds it (its subscribe was sent) }
      Sent: Boolean;
    end;

    { owns one client and its API component; its socket events reach the
      engine only while its generation is the current one }
    TSink = class
    private
      FBroker: TsgcTraderBroker_Gate;
      FWS: TsgcWS_API_GateIO;
      FClient: TsgcWebSocketClient;
      FFutures: Boolean;
      FGeneration: Integer;
      function DoCurrent: Boolean;
      procedure DoPush(aConn: Boolean; const aRaw: string);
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
    FTestnet: Boolean;
    FSinks: array [Boolean] of TSink;
    FRetired: TsgcTraderRetiredSinks;
    FGen: array [Boolean] of Integer;
    { engine worker only }
    FUp: array [Boolean] of Boolean;
    FConnected: Boolean;
    { the books of this connection are subscribed again once both are up }
    FRefreshBooks: array [Boolean] of Boolean;
    FStreams: TDictionary<string, TStreamEntry>;
    { by DoMarketKey (market and native symbol) }
    FMarkets: TDictionary<string, TsgcTraderGateMarket>;
    FBook: TsgcTraderGateBookUpdate;
    { credentials, any thread under FCredLock }
    FCredLock: TCriticalSection;
    FApiKey: string;
    FApiSecret: string;
    { private session, engine worker only }
    FPrivateConnected: Boolean;
    FPrivateReady: Boolean;
    FPrivSent: array [Boolean] of Boolean;
    FPendingAcks: array [Boolean] of Integer;
    FUserId: string;
    FUserIdPending: Boolean;
    FDualMode: Boolean;
    FFuturesRefresh: Boolean;
    function DoMarketKey(aFutures: Boolean; const aNative: string): string;
    function DoFindMarket(const aSymbol: string;
      out aMarket: TsgcTraderGateMarket): Boolean;
    function DoWeight: TsgcTraderRateCost;
    function DoFetch(aClient: TObject; const aKey: string;
      const aCall: TFunc<TsgcHTTP_API_GateIO, string>): string;
    function DoErrorText(E: Exception): string;
    function DoRestError(const aWhat, aSymbol: string): TsgcTraderRestError;
    function DoStreamKey(aStream: TsgcTraderStream; const aSymbol: string;
      aInterval: TsgcTraderInterval): string;
    function DoCreateSink(aFutures: Boolean): TSink;
    procedure DoRetire(aFutures: Boolean);
    procedure DoSocketPush(const aChannel, aRaw: string);
    function DoCanWrite(aFutures: Boolean): Boolean;
    procedure DoSendStream(const aEntry: TStreamEntry; aSubscribe: Boolean);
    procedure DoSendAll(aFutures: Boolean);
    procedure DoMarkUnsent(aFutures: Boolean);
    procedure DoResubscribeBooks(aFutures: Boolean);
    procedure DoApplyInstruments(const aSpot,
      aFutures: TsgcTraderGateInstruments);
    procedure DoHandleData(aFutures: Boolean; const aRaw: string);
    procedure DoHandleConn(aFutures: Boolean; const aRaw: string);
    function DoFindNative(aFutures: Boolean; const aNative: string;
      out aMarket: TsgcTraderGateMarket): Boolean;
    function DoFetchPrivate(aClient: TObject; const aKey: string;
      const aCall: TFunc<TsgcHTTP_API_GateIO, string>): string;
    function DoErrorLabel(E: Exception): string;
    function DoIsDefinite(E: Exception): Boolean;
    procedure DoPenalize(E: Exception);
    procedure DoOrderError(const aClientOrderId, aSymbol: string; E: Exception);
    procedure DoStartPrivate;
    procedure DoSubscribePrivate(aFutures: Boolean);
    procedure DoPrivateAck(aFutures: Boolean;
      const aRoute: TsgcTraderGateRoute);
    procedure DoCheckPrivateReady;
    procedure DoPrivateDown;
    procedure DoHandlePrivate(aFutures: Boolean;
      const aRoute: TsgcTraderGateRoute; const aRaw: string);
    procedure DoRefreshFutures;
    procedure DoQueryByClientId(const aOrder: TsgcTraderOrder;
      aAfterCancel: Boolean);
    procedure DoCancelUnknown(const aClientOrderId, aReason: string);
    procedure DoCancelNotFound(const aClientOrderId, aSymbol: string);
    procedure DoUpdateLeverage(const aSymbol: string; aLeverage: Integer;
      aSetMode: Boolean; aMode: TsgcTraderMarginMode);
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
      const aTimeSource: TsgcTraderTimeSource = nil; aTestnet: Boolean = False);
    destructor Destroy; override;
    procedure SetCredentials(const aApiKey, aApiSecret: string);
    function SupportedOrderKinds: TsgcTraderOrderKinds; override;
  end;

implementation

uses
  // sgc
  sgcWebSocket_Client_Base, sgcTrader_Log;

const
  { longest wait of the destructor for a start or stop thread of a client }
  CS_SGCTRADER_GATE_QUIESCE_MS = 30000;
  CS_PATH_TIME = '/api/v4/spot/time';
  CS_PATH_PAIRS = '/api/v4/spot/currency_pairs';
  CS_PATH_CONTRACTS = '/api/v4/futures/usdt/contracts';
  CS_PATH_SPOT_CANDLES = '/api/v4/spot/candlesticks';
  CS_PATH_FUTURES_CANDLES = '/api/v4/futures/usdt/candlesticks';
  CS_PATH_ACCOUNT_DETAIL = '/api/v4/account/detail';
  CS_PATH_SPOT_ORDERS = '/api/v4/spot/orders';
  CS_PATH_SPOT_OPEN_ORDERS = '/api/v4/spot/open_orders';
  CS_PATH_SPOT_ACCOUNTS = '/api/v4/spot/accounts';
  CS_PATH_FUTURES_ORDERS = '/api/v4/futures/usdt/orders';
  CS_PATH_FUTURES_POSITIONS = '/api/v4/futures/usdt/positions';
  CS_PATH_FUTURES_ACCOUNTS = '/api/v4/futures/usdt/accounts';
  { every pair or contract of a private channel }
  CS_SGCTRADER_GATE_ALL = '!all';
  { subscribe confirmations per connection: spot orders, usertrades and
    balances; futures orders, usertrades and positions }
  CS_SGCTRADER_GATE_PRIVATE_ACKS = 3;

type
  TsgcTraderGateWS = class(TsgcWS_API_GateIO)
  public
    property NotifyEvents;
  end;

  { the client of a sink: TsgcTraderWSClient tracks its start and stop
    requests }
  TsgcTraderGateClient = class(TsgcTraderWSClient)
  end;

  TsgcTraderGateLevels = array [0 .. $FFFFFF] of TsgcTraderBookLevel;
  PsgcTraderGateLevels = ^TsgcTraderGateLevels;

  { exposes the public GET of the sgcWebSockets client (server time) }
  TsgcTraderGateRestClient = class(TsgcHTTP_API_GateIO)
  public
    function Send(const aPath: string): string;
    function SendPrivate(const aPath: string): string;
  end;

function DoIsPrivateChannel(const aName: string): Boolean;
begin
  Result := EndsStr('.orders', aName) or EndsStr('.usertrades', aName) or
    EndsStr('.balances', aName) or EndsStr('.positions', aName);
end;

function TsgcTraderGateRestClient.SendPrivate(const aPath: string): string;
begin
  Result := DoHTTP_GET_PRIVATE(aPath);
end;

function TsgcTraderGateRestClient.Send(const aPath: string): string;
begin
  Result := DoHTTP_GET(aPath);
end;

procedure DoSetupSocket(aClient: TsgcWebSocketClient; aWS: TsgcWS_API_GateIO;
  aFutures, aTestnet: Boolean);
begin
  aClient.NotifyEvents := neNoSync;
  aClient.TLSOptions.IOHandler := iohSChannel;
  sgcTraderSetConnectTimeouts(aClient);
  aClient.WatchDog.Interval := CS_SGCTRADER_GATE_RECONNECT_FIRST_S;
  aClient.WatchDog.MaxInterval := CS_SGCTRADER_GATE_RECONNECT_MAX_S;
  aClient.WatchDog.Backoff := wdbExponential;
  aClient.WatchDog.BackoffMultiplier := 2;
  aClient.WatchDog.Jitter := 0;
  aClient.WatchDog.Attempts := 0;
  aClient.WatchDog.Enabled := True;
  // ... the component sends spot.ping or futures.ping on the heartbeat
  aClient.HeartBeat.Interval := CS_SGCTRADER_GATE_PING_S;
  aClient.HeartBeat.Enabled := True;
  // ... NotifyEvents is protected in the component: the subclass publishes it
  TsgcTraderGateWS(aWS).NotifyEvents := neNoSync;
  aWS.RawMessages := True;
  aWS.GateIO.Resubscribe := False;
  aWS.GateIO.ApiKey := '';
  aWS.GateIO.ApiSecret := '';
  aWS.GateIO.TestNet := aTestnet;
  aWS.GateIO.Settle := giosUSDT;
  aWS.GateIO.SizeDecimal := aFutures;
  if aFutures then
    aWS.GateIOChannel := giocFutures
  else
    aWS.GateIOChannel := giocSpot;
  aWS.Client := aClient;
end;

{ TsgcTraderBroker_Gate.TSink }

destructor TsgcTraderBroker_Gate.TSink.Destroy;
begin
  if FClient <> nil then
  begin
    FClient.WatchDog.Enabled := False;
    // ... a start or stop thread may still be queued or connecting
    TsgcTraderWSClient(FClient).WaitIdle(CS_SGCTRADER_GATE_QUIESCE_MS);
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

function TsgcTraderBroker_Gate.TSink.DoCurrent: Boolean;
begin
  // ... an aligned Integer read is atomic
  Result := FGeneration = FBroker.FGen[FFutures];
end;

procedure TsgcTraderBroker_Gate.TSink.DoPush(aConn: Boolean;
  const aRaw: string);
var
  vChannel: string;
begin
  if not DoCurrent then
    Exit;
  if FFutures then
  begin
    if aConn then
      vChannel := CS_SGCTRADER_GATE_CH_FUTURES_CONN
    else
      vChannel := CS_SGCTRADER_GATE_CH_FUTURES;
  end
  else if aConn then
    vChannel := CS_SGCTRADER_GATE_CH_SPOT_CONN
  else
    vChannel := CS_SGCTRADER_GATE_CH_SPOT;
  FBroker.DoSocketPush(vChannel, aRaw);
end;

procedure TsgcTraderBroker_Gate.TSink.DoStart;
begin
  TsgcTraderWSClient(FClient).Request(True);
end;

procedure TsgcTraderBroker_Gate.TSink.DoStop;
begin
  TsgcTraderWSClient(FClient).Request(False);
end;

function TsgcTraderBroker_Gate.TSink.DoStopped: Boolean;
begin
  // ... Active reads the connection pointer of the client, it does not
  // ... touch the socket
  Result := (FClient = nil) or (TsgcTraderWSClient(FClient).Idle and
    not FClient.Active);
end;

procedure TsgcTraderBroker_Gate.TSink.OnConnect(Connection: TsgcWSConnection);
begin
  if DoCurrent then
    DoPush(True, CS_SGCTRADER_GATE_CONN_UP)
  else
    // ... a start that ran after the stop of a retired client: close it
    DoStop;
end;

procedure TsgcTraderBroker_Gate.TSink.OnDisconnect(Connection: TsgcWSConnection;
  Code: Integer);
begin
  DoPush(True, CS_SGCTRADER_GATE_CONN_DOWN);
end;

procedure TsgcTraderBroker_Gate.TSink.OnMessage(Connection: TsgcWSConnection;
  const Text: string);
begin
  DoPush(False, Text);
end;

procedure TsgcTraderBroker_Gate.TSink.OnError(Connection: TsgcWSConnection;
  const Error: string);
begin
  DoPush(True, CS_SGCTRADER_GATE_CONN_ERROR + Error);
end;

procedure TsgcTraderBroker_Gate.TSink.OnException(Connection: TsgcWSConnection;
  E: Exception);
begin
  // ... a failed connect arrives here; a graceful close is a disconnect
  DoPush(True, sgcTraderSocketExceptionItem(E, CS_SGCTRADER_GATE_CONN_ERROR,
    CS_SGCTRADER_GATE_CONN_CLOSED));
end;

procedure TsgcTraderBroker_Gate.TSink.OnBeforeWatchDog(Sender: TObject;
  var Handled: Boolean);
begin
  // ... the WatchDog keeps its timer and attempts; its start goes through
  // ... DoStart so the destructor knows about the thread
  Handled := True;
  if DoCurrent and not FClient.Active then
    DoStart;
end;

{ TsgcTraderBroker_Gate }

constructor TsgcTraderBroker_Gate.Create(const aBrokerId, aProfile: string;
  const aTimeSource: TsgcTraderTimeSource; aTestnet: Boolean);
begin
  inherited Create(aBrokerId, aProfile, aTimeSource);
  FTestnet := aTestnet;
  // ... the testnet is a host of its own (api-testnet.gateapi.io and
  // ... ws-testnet.gate.com, GateIOOptions.TestNet and GateIO.TestNet)
  SetCapabilities([bcSpot, bcLinearPerp, bcAmend, bcTestnet, bcLeverage,
    bcMarginMode], CS_SGCTRADER_GATE_CLIENT_ID_LEN);
  FCredLock := TCriticalSection.Create;
  RateLimiter.AddBucket(CS_SGCTRADER_GATE_BUCKET_REST,
    CS_SGCTRADER_GATE_REST_PER_WINDOW, CS_SGCTRADER_GATE_REST_WINDOW_MS);
  FStreams := TDictionary<string, TStreamEntry>.Create;
  FMarkets := TDictionary<string, TsgcTraderGateMarket>.Create;
  FRetired := TsgcTraderRetiredSinks.Create;
  FBook.Init(2 * CS_SGCTRADER_GATE_BOOK_DEPTH);
end;

destructor TsgcTraderBroker_Gate.Destroy;
begin
  inherited;
  // ... Stop (inherited) retires the sinks on the engine worker; a broker
  // ... that was never started may still hold them
  DoRetire(False);
  DoRetire(True);
  FRetired.Free;
  FMarkets.Free;
  FStreams.Free;
  FCredLock.Free;
end;

function TsgcTraderBroker_Gate.DoMarketKey(aFutures: Boolean;
  const aNative: string): string;
begin
  if aFutures then
    Result := 'F|' + aNative
  else
    Result := 'S|' + aNative;
end;

function TsgcTraderBroker_Gate.DoFindMarket(const aSymbol: string;
  out aMarket: TsgcTraderGateMarket): Boolean;
var
  vInstrument: TsgcTraderInstrument;
begin
  Result := Instruments.TryGet(BrokerId, aSymbol, vInstrument) and
    FMarkets.TryGetValue(DoMarketKey(vInstrument.Kind = tmkLinearPerp,
    vInstrument.NativeSymbol), aMarket);
end;

function TsgcTraderBroker_Gate.DoWeight: TsgcTraderRateCost;
begin
  Result := TsgcTraderRateCost.Create(CS_SGCTRADER_GATE_BUCKET_REST, 1);
end;

function TsgcTraderBroker_Gate.DoFetch(aClient: TObject; const aKey: string;
  const aCall: TFunc<TsgcHTTP_API_GateIO, string>): string;
var
  vCall: TFunc<TsgcHTTP_API_GateIO, string>;
begin
  vCall := aCall;
  Result := FetchRest(aClient, aKey, function(aRestClient: TObject): string
    begin
      try
        Result := vCall(TsgcHTTP_API_GateIO(aRestClient));
      except
        on E: EsgcHTTPAPIProtocolException do
          raise EsgcTraderBrokerHttp.Create(E.ErrorCode, E.RetryAfterMs,
            E.ErrorMessage);
      end;
    end);
end;

function TsgcTraderBroker_Gate.DoErrorText(E: Exception): string;
begin
  if E is EsgcTraderBrokerHttp then
    Result := 'HTTP ' + IntToStr(EsgcTraderBrokerHttp(E).Status) + ' ' +
      Copy(EsgcTraderBrokerHttp(E).Body, 1, 200)
  else
    Result := E.Message;
end;

function TsgcTraderBroker_Gate.DoRestError(const aWhat, aSymbol: string)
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

function TsgcTraderBroker_Gate.DoStreamKey(aStream: TsgcTraderStream;
const aSymbol: string; aInterval: TsgcTraderInterval): string;
begin
  Result := IntToStr(Ord(aStream)) + '|' + aSymbol;
  if aStream = stCandles then
    Result := Result + '|' + IntToStr(Ord(aInterval));
end;

function TsgcTraderBroker_Gate.DoCreateSink(aFutures: Boolean): TSink;
var
  vClient: TsgcTraderGateClient;
  vWS: TsgcTraderGateWS;
begin
  Result := TSink.Create;
  try
    Result.FBroker := Self;
    Result.FFutures := aFutures;
    // ... from here on the events of the earlier sinks are stale
    Result.FGeneration := TInterlocked.Increment(FGen[aFutures]);
    vClient := TsgcTraderGateClient.Create(nil);
    Result.FClient := vClient;
    vWS := TsgcTraderGateWS.Create(nil);
    Result.FWS := vWS;
    vClient.OnConnect := Result.OnConnect;
    vClient.OnDisconnect := Result.OnDisconnect;
    vClient.OnMessage := Result.OnMessage;
    vClient.OnError := Result.OnError;
    vClient.OnException := Result.OnException;
    vClient.OnBeforeWatchDog := Result.OnBeforeWatchDog;
    DoSetupSocket(vClient, vWS, aFutures, FTestnet);
    // ... the private subscribes carry the auth object of these keys
    FCredLock.Enter;
    try
      vWS.GateIO.ApiKey := FApiKey;
      vWS.GateIO.ApiSecret := FApiSecret;
    finally
      FCredLock.Leave;
    end;
  except
    Result.Free;
    raise;
  end;
end;

procedure TsgcTraderBroker_Gate.DoRetire(aFutures: Boolean);
var
  vSink: TSink;
begin
  vSink := FSinks[aFutures];
  if vSink = nil then
    Exit;
  FSinks[aFutures] := nil;
  // ... every later event of it is stale
  TInterlocked.Increment(FGen[aFutures]);
  vSink.FClient.WatchDog.Enabled := False;
  // ... returns at once, a thread of the component disconnects
  vSink.DoStop;
  FRetired.Add(vSink, vSink.DoStopped);
end;

procedure TsgcTraderBroker_Gate.DoSocketPush(const aChannel, aRaw: string);
begin
  PushInbound(aChannel, Clock.LocalNow, aRaw, False);
end;

function TsgcTraderBroker_Gate.DoCanWrite(aFutures: Boolean): Boolean;
begin
  Result := FUp[aFutures] and (FSinks[aFutures] <> nil);
end;

procedure TsgcTraderBroker_Gate.DoSendStream(const aEntry: TStreamEntry;
aSubscribe: Boolean);
var
  vWS: TsgcWS_API_GateIO;
  vInterval: string;
begin
  vWS := FSinks[aEntry.Futures].FWS;
  case aEntry.Stream of
    stBook:
      if aSubscribe then
        vWS.SubscribeOrderBookV2(aEntry.Native,
          IntToStr(CS_SGCTRADER_GATE_BOOK_DEPTH))
      else
        vWS.UnSubscribeOrderBookV2(aEntry.Native,
          IntToStr(CS_SGCTRADER_GATE_BOOK_DEPTH));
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
      begin
        vInterval := sgcTraderGateIntervalText(aEntry.Interval, aEntry.Futures);
        if aSubscribe then
          vWS.SubscribeCandlesticks(aEntry.Native, vInterval)
        else
          vWS.UnSubscribeCandlesticks(aEntry.Native, vInterval);
      end;
  end;
end;

procedure TsgcTraderBroker_Gate.DoSendAll(aFutures: Boolean);
var
  vKeys: TArray<string>;
  vEntry: TStreamEntry;
  i: Integer;
begin
  if not DoCanWrite(aFutures) then
    Exit;
  vKeys := FStreams.Keys.ToArray;
  for i := 0 to High(vKeys) do
  begin
    vEntry := FStreams[vKeys[i]];
    if vEntry.Sent or (vEntry.Futures <> aFutures) then
      Continue;
    DoSendStream(vEntry, True);
    vEntry.Sent := True;
    FStreams[vKeys[i]] := vEntry;
  end;
end;

procedure TsgcTraderBroker_Gate.DoMarkUnsent(aFutures: Boolean);
var
  vKeys: TArray<string>;
  vEntry: TStreamEntry;
  i: Integer;
begin
  vKeys := FStreams.Keys.ToArray;
  for i := 0 to High(vKeys) do
  begin
    vEntry := FStreams[vKeys[i]];
    if vEntry.Futures <> aFutures then
      Continue;
    vEntry.Sent := False;
    FStreams[vKeys[i]] := vEntry;
  end;
end;

procedure TsgcTraderBroker_Gate.DoResubscribeBooks(aFutures: Boolean);
var
  vEntry: TStreamEntry;
begin
  if not DoCanWrite(aFutures) then
    Exit;
  // ... the venue sends a new full snapshot after a new subscribe
  for vEntry in FStreams.Values do
    if (vEntry.Stream = stBook) and (vEntry.Futures = aFutures) and vEntry.Sent
    then
    begin
      DoSendStream(vEntry, False);
      DoSendStream(vEntry, True);
    end;
end;

procedure TsgcTraderBroker_Gate.DoTick;
begin
  inherited;
  // ... a stopped sink is freed once its stop has completed
  FRetired.Sweep(Clock.LocalNow);
end;

procedure TsgcTraderBroker_Gate.DoConnectPublic;
var
  vFutures: Boolean;
begin
  // ... returns at once: every outcome comes back as a conn item
  for vFutures := False to True do
  begin
    if FSinks[vFutures] = nil then
      FSinks[vFutures] := DoCreateSink(vFutures);
    FSinks[vFutures].DoStart;
  end;
end;

procedure TsgcTraderBroker_Gate.DoConnectPrivate;
begin
  // ... no connection of its own: the private channels are subscribed on
  // ... the public connections once both are up
  DoStartPrivate;
end;

procedure TsgcTraderBroker_Gate.DoDisconnect;
var
  vFutures: Boolean;
begin
  for vFutures := False to True do
  begin
    DoRetire(vFutures);
    FUp[vFutures] := False;
    FRefreshBooks[vFutures] := False;
    // ... a new connection holds nothing: every stream is sent again
    DoMarkUnsent(vFutures);
  end;
  FConnected := False;
  FPrivateConnected := False;
  FPrivateReady := False;
  FPrivSent[False] := False;
  FPrivSent[True] := False;
  FPendingAcks[False] := 0;
  FPendingAcks[True] := 0;
end;

procedure TsgcTraderBroker_Gate.DoSubscribe(const aSymbol: string;
aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vMarket: TsgcTraderGateMarket;
  vStream: TsgcTraderStream;
  vEntry: TStreamEntry;
  vKey: string;
begin
  if not DoFindMarket(aSymbol, vMarket) then
    raise EsgcTraderBroker.Create('unknown instrument ' + aSymbol);
  if (stCandles in aStreams) and
    (sgcTraderGateIntervalText(aInterval, vMarket.Futures) = '') then
    raise EsgcTraderBroker.Create('Gate has no candles of this interval');
  for vStream := Low(TsgcTraderStream) to High(TsgcTraderStream) do
  begin
    if not(vStream in aStreams) then
      Continue;
    vKey := DoStreamKey(vStream, aSymbol, aInterval);
    if FStreams.ContainsKey(vKey) then
      Continue;
    vEntry.Symbol := aSymbol;
    vEntry.Native := vMarket.Native;
    vEntry.Futures := vMarket.Futures;
    vEntry.Stream := vStream;
    vEntry.Interval := aInterval;
    vEntry.Sent := False;
    // ... a book subscribe brings its own full snapshot
    if DoCanWrite(vEntry.Futures) then
    begin
      DoSendStream(vEntry, True);
      vEntry.Sent := True;
    end;
    FStreams.Add(vKey, vEntry);
  end;
end;

procedure TsgcTraderBroker_Gate.DoUnsubscribe(const aSymbol: string;
aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vStream: TsgcTraderStream;
  vEntry: TStreamEntry;
  vKey: string;
begin
  for vStream := Low(TsgcTraderStream) to High(TsgcTraderStream) do
  begin
    if not(vStream in aStreams) then
      Continue;
    vKey := DoStreamKey(vStream, aSymbol, aInterval);
    if not FStreams.TryGetValue(vKey, vEntry) then
      Continue;
    FStreams.Remove(vKey);
    if vEntry.Sent and DoCanWrite(vEntry.Futures) then
      DoSendStream(vEntry, False);
  end;
end;

procedure TsgcTraderBroker_Gate.DoResyncBook(const aSymbol: string);
var
  vEntry: TStreamEntry;
begin
  // ... a stream not sent yet brings its snapshot with its first subscribe
  if not FStreams.TryGetValue(DoStreamKey(stBook, aSymbol, ti1m), vEntry) or
    not vEntry.Sent or not DoCanWrite(vEntry.Futures) then
    Exit;
  // ... Order Book V2: on a discontinuity unsubscribe and subscribe again,
  // ... the venue then pushes a new full snapshot
  DoSendStream(vEntry, False);
  DoSendStream(vEntry, True);
end;

function TsgcTraderBroker_Gate.DoSequencePolicy(const aSymbol: string)
  : TsgcTraderBookSeqPolicy;
begin
  Result := bspGate;
end;

procedure TsgcTraderBroker_Gate.DoHandleData(aFutures: Boolean;
const aRaw: string);
var
  vRoute: TsgcTraderGateRoute;
  vMarket: TsgcTraderGateMarket;
  vTicker: TsgcTraderTicker;
  vFunding: TsgcTraderFunding;
  vHasFunding: Boolean;
  vTrades: TArray<TsgcTraderTrade>;
  vCandles: TArray<TsgcTraderCandle>;
  vInterval: TsgcTraderInterval;
  i: Integer;
begin
  if not sgcTraderGateRoute(aRaw, vRoute) then
  begin
    ReportMessage(bekError, '', 'Gate: malformed message ' + Copy(aRaw,
      1, 200));
    Exit;
  end;
  if vRoute.Channel = gchPong then
  begin
    NotifyPublicMessage(0);
    Exit;
  end;
  if (vRoute.Event = 'subscribe') or (vRoute.Event = 'unsubscribe') then
  begin
    if (vRoute.Event = 'subscribe') and DoIsPrivateChannel(vRoute.ChannelName)
    then
    begin
      DoPrivateAck(aFutures, vRoute);
      Exit;
    end;
    if vRoute.Error <> '' then
      ReportMessage(bekError, '', 'Gate refused ' + vRoute.Event + ' ' +
        vRoute.ChannelName + ': ' + vRoute.Error);
    Exit;
  end;
  if DoIsPrivateChannel(vRoute.ChannelName) then
  begin
    if vRoute.Event = 'update' then
      DoHandlePrivate(aFutures, vRoute, aRaw);
    Exit;
  end;
  if (vRoute.Event <> 'update') or not FMarkets.TryGetValue
    (DoMarketKey(aFutures, vRoute.Native), vMarket) then
    Exit;
  case vRoute.Channel of
    gchBook:
      if sgcTraderGateParseBook(aRaw, vMarket, FBook) then
      begin
        NotifyPublicMessage(FBook.Time);
        ApplyBookDelta(vMarket.Symbol, Slice(PsgcTraderGateLevels(FBook.Bids)^,
          FBook.BidCount), Slice(PsgcTraderGateLevels(FBook.Asks)^,
          FBook.AskCount), FBook.SeqInfo(CS_SGCTRADER_GATE_BOOK_DEPTH));
      end
      else
        ReportMessage(bekError, vMarket.Symbol, 'Gate: malformed book ' +
          Copy(aRaw, 1, 200));
    gchTrades:
      if sgcTraderGateParseTrades(aRaw, vMarket, vTrades) then
      begin
        for i := 0 to High(vTrades) do
          ApplyTrade(vTrades[i]);
        if Length(vTrades) > 0 then
          NotifyPublicMessage(vTrades[High(vTrades)].Time);
      end
      else
        ReportMessage(bekError, vMarket.Symbol, 'Gate: malformed trade ' +
          Copy(aRaw, 1, 200));
    gchTicker:
      begin
        if not TryGetTicker(vMarket.Symbol, vTicker) then
          vTicker := Default (TsgcTraderTicker);
        if not TryGetFunding(vMarket.Symbol, vFunding) then
          vFunding := Default (TsgcTraderFunding);
        if sgcTraderGateParseTicker(aRaw, vMarket, vTicker, vFunding,
          vHasFunding) then
        begin
          NotifyPublicMessage(vTicker.Time);
          ApplyTicker(vTicker);
          if vHasFunding then
            ApplyFunding(vFunding);
        end;
      end;
    gchCandles:
      if sgcTraderGateParseCandles(aRaw, vMarket, vInterval, vCandles) then
      begin
        NotifyPublicMessage(0);
        for i := 0 to High(vCandles) do
          ApplyCandle(vMarket.Symbol, vInterval, vCandles[i]);
      end;
  end;
end;

procedure TsgcTraderBroker_Gate.DoHandleConn(aFutures: Boolean;
const aRaw: string);
begin
  if aRaw = CS_SGCTRADER_GATE_CONN_UP then
  begin
    if FUp[aFutures] then
      Exit;
    FUp[aFutures] := True;
    DoSendAll(aFutures);
    if FUp[not aFutures] and not FConnected then
    begin
      FConnected := True;
      NotifyPublicConnected;
      // ... the books of the connection that stayed up were cleared too
      if FRefreshBooks[not aFutures] then
        DoResubscribeBooks(not aFutures);
      FRefreshBooks[False] := False;
      FRefreshBooks[True] := False;
      DoStartPrivate;
    end;
  end
  else if aRaw = CS_SGCTRADER_GATE_CONN_DOWN then
  begin
    // ... a new connection holds nothing: its streams are sent again
    DoMarkUnsent(aFutures);
    FUp[aFutures] := False;
    // ... the private channels of both connections are subscribed again
    DoPrivateDown;
    if FConnected then
    begin
      FConnected := False;
      FRefreshBooks[not aFutures] := FUp[not aFutures];
      NotifyPublicDisconnected;
    end;
  end
  else if StartsStr(CS_SGCTRADER_GATE_CONN_CLOSED, aRaw) then
    sgcTraderLog.Info('Gate', 'the venue closed the connection, ' + Copy(aRaw,
      Length(CS_SGCTRADER_GATE_CONN_CLOSED) + 1, MaxInt))
  else if StartsStr(CS_SGCTRADER_GATE_CONN_ERROR, aRaw) then
    ReportMessage(bekError, '', 'Gate: ' + Copy(aRaw,
      Length(CS_SGCTRADER_GATE_CONN_ERROR) + 1, MaxInt));
end;

procedure TsgcTraderBroker_Gate.DoHandleMessage(const aChannel, aRaw: string;
aRecvMs: Int64);
begin
  if aChannel = CS_SGCTRADER_GATE_CH_SPOT then
    DoHandleData(False, aRaw)
  else if aChannel = CS_SGCTRADER_GATE_CH_FUTURES then
    DoHandleData(True, aRaw)
  else if aChannel = CS_SGCTRADER_GATE_CH_SPOT_CONN then
    DoHandleConn(False, aRaw)
  else if aChannel = CS_SGCTRADER_GATE_CH_FUTURES_CONN then
    DoHandleConn(True, aRaw);
end;

function TsgcTraderBroker_Gate.DoCreateRestClient: TObject;
var
  vClient: TsgcTraderGateRestClient;
begin
  vClient := TsgcTraderGateRestClient.Create(nil);
  try
    // SChannel as the WebSocket client: the app ships no OpenSSL libraries
    vClient.TLSOptions.IOHandler := iohSChannel;
    sgcTraderSetRestTimeouts(vClient);
    vClient.GateIOOptions.TestNet := FTestnet;
    vClient.GateIOOptions.Settle := giosUSDT;
    vClient.GateIOOptions.SizeDecimal := True;
  except
    vClient.Free;
    raise;
  end;
  Result := vClient;
end;

procedure TsgcTraderBroker_Gate.DoApplyInstruments(const aSpot,
  aFutures: TsgcTraderGateInstruments);
var
  vList: TArray<TsgcTraderInstrument>;
  vMarket: TsgcTraderGateMarket;
  vSkipped: Integer;

  procedure DoAdd(const aItems: TsgcTraderGateInstruments);
  var
    i: Integer;
  begin
    for i := 0 to High(aItems.Items) do
      if vMarket.Init(aItems.Items[i].Instrument, aItems.Items[i].QtyStep) then
      begin
        FMarkets.AddOrSetValue(DoMarketKey(vMarket.Futures,
          vMarket.Native), vMarket);
        vList := vList + [aItems.Items[i].Instrument];
      end
      else
        Inc(vSkipped);
  end;

begin
  FMarkets.Clear;
  vList := nil;
  vSkipped := aSpot.Skipped + aFutures.Skipped;
  DoAdd(aSpot);
  DoAdd(aFutures);
  if vSkipped > 0 then
    sgcTraderLog.Info('Gate', IntToStr(vSkipped) +
      ' pairs and contracts skipped (pre-market, inverse, delisted or' +
      ' not BASE_QUOTE)');
  ApplyInstruments(vList);
end;

procedure TsgcTraderBroker_Gate.DoLoadInstruments;
begin
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight, DoWeight, DoWeight],
    procedure(aClient: TObject)
    var
      vSend, vRecv, vServer: Int64;
      vSpot, vFutures: TsgcTraderGateInstruments;
    begin
      vSend := Clock.LocalNow;
      vServer := sgcTraderGateParseServerTime(DoFetch(aClient,
        'GET ' + CS_PATH_TIME, function(aRest: TsgcHTTP_API_GateIO): string
        begin
          Result := TsgcTraderGateRestClient(aRest).Send(CS_PATH_TIME);
        end));
      vRecv := Clock.LocalNow;
      NotifyServerTime(vSend, vServer, vRecv);
      vSpot := sgcTraderGateParseSpotPairs(DoFetch(aClient,
        'GET ' + CS_PATH_PAIRS, function(aRest: TsgcHTTP_API_GateIO): string
        begin
          Result := aRest.GetCurrencyPairs;
        end), BrokerId);
      vFutures := sgcTraderGateParseContracts(DoFetch(aClient,
        'GET ' + CS_PATH_CONTRACTS, function(aRest: TsgcHTTP_API_GateIO): string
        begin
          Result := aRest.ListFuturesContracts;
        end), BrokerId);
      PostCommand(procedure
        begin
          DoApplyInstruments(vSpot, vFutures);
        end);
    end, DoRestError('Load instruments', '')));
end;

procedure TsgcTraderBroker_Gate.DoRequestCandles(const aSymbol: string;
aInterval: TsgcTraderInterval; aEndTime: Int64; aCount: Integer);
var
  vMarket: TsgcTraderGateMarket;
  vSymbol, vText, vNative, vKey: string;
  vMax, vCount: Integer;
  vFrom, vTo, vIntervalMs: Int64;
  vFutures: Boolean;
  vMultiplier: Double;
begin
  if aCount <= 0 then
    Exit;
  if not DoFindMarket(aSymbol, vMarket) then
  begin
    ReportMessage(bekError, aSymbol, 'Candles: unknown instrument');
    Exit;
  end;
  vText := sgcTraderGateIntervalText(aInterval, vMarket.Futures);
  if vText = '' then
  begin
    ReportMessage(bekError, aSymbol, 'Candles: unknown interval');
    Exit;
  end;
  vFutures := vMarket.Futures;
  vMultiplier := vMarket.Multiplier;
  vNative := vMarket.Native;
  vSymbol := aSymbol;
  vIntervalMs := sgcTraderIntervalMs(aInterval);
  if vFutures then
    vMax := CS_SGCTRADER_GATE_FUTURES_CANDLES_MAX
  else
    vMax := CS_SGCTRADER_GATE_SPOT_CANDLES_MAX;
  vCount := aCount;
  if vCount > vMax then
    vCount := vMax;
  // ... paging back: the vCount bars that open at or before aEndTime
  vFrom := 0;
  vTo := 0;
  if aEndTime > 0 then
  begin
    vTo := aEndTime div 1000;
    vFrom := vTo - (vCount - 1) * (vIntervalMs div 1000);
  end;
  if vFutures then
    vKey := 'GET ' + CS_PATH_FUTURES_CANDLES + '?contract=' + vNative
  else
    vKey := 'GET ' + CS_PATH_SPOT_CANDLES + '?currency_pair=' + vNative;
  vKey := vKey + '&interval=' + vText;
  if aEndTime > 0 then
    vKey := vKey + '&from=' + IntToStr(vFrom) + '&to=' + IntToStr(vTo)
  else
    vKey := vKey + '&limit=' + IntToStr(vCount);
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vAll, vCandles: TArray<TsgcTraderCandle>;
      vBody: string;
      i: Integer;
    begin
      vBody := DoFetch(aClient, vKey,
        function(aRest: TsgcHTTP_API_GateIO): string
        begin
          if vFutures then
            Result := aRest.GetFuturesCandlesticks(vNative, vText, vCount,
              vFrom, vTo)
          else
            Result := aRest.GetCandlesticks(vNative, vText, vCount, vFrom, vTo);
        end);
      if vFutures then
        vAll := sgcTraderGateParseFuturesCandles(vBody, vMultiplier,
          vIntervalMs, Clock.LocalNow)
      else
        vAll := sgcTraderGateParseSpotCandles(vBody);
      vCandles := nil;
      for i := 0 to High(vAll) do
        if (aEndTime <= 0) or (vAll[i].OpenTime <= aEndTime) then
          vCandles := vCandles + [vAll[i]];
      if Length(vCandles) > vCount then
        vCandles := Copy(vCandles, Length(vCandles) - vCount, vCount);
      if Length(vCandles) = 0 then
      begin
        ReportMessage(bekInfo, vSymbol, CS_SGCTRADER_GATE_NO_HISTORY);
        Exit;
      end;
      PostCommand(procedure
        begin
          ApplyCandleHistory(vSymbol, aInterval, vCandles);
        end);
    end, DoRestError('Candles', aSymbol)));
end;

{ private half }

procedure TsgcTraderBroker_Gate.SetCredentials(const aApiKey,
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

function TsgcTraderBroker_Gate.SupportedOrderKinds: TsgcTraderOrderKinds;
begin
  // ... stops and take profits are price triggered orders at Gate (not in
  // ... this adapter)
  Result := [tokMarket, tokLimit, tokLimitMaker];
end;

function TsgcTraderBroker_Gate.DoFindNative(aFutures: Boolean;
const aNative: string; out aMarket: TsgcTraderGateMarket): Boolean;
begin
  Result := FMarkets.TryGetValue(DoMarketKey(aFutures, aNative), aMarket);
end;

function TsgcTraderBroker_Gate.DoFetchPrivate(aClient: TObject;
const aKey: string; const aCall: TFunc<TsgcHTTP_API_GateIO, string>): string;
var
  vCall: TFunc<TsgcHTTP_API_GateIO, string>;
begin
  vCall := aCall;
  Result := DoFetch(aClient, aKey, function(aRest: TsgcHTTP_API_GateIO): string
    begin
      FCredLock.Enter;
      try
        aRest.GateIOOptions.ApiKey := FApiKey;
        aRest.GateIOOptions.ApiSecret := FApiSecret;
      finally
        FCredLock.Leave;
      end;
      Result := vCall(aRest);
    end);
end;

function TsgcTraderBroker_Gate.DoErrorLabel(E: Exception): string;
begin
  if E is EsgcTraderBrokerHttp then
    Result := sgcTraderGateErrorLabel(EsgcTraderBrokerHttp(E).Body)
  else
    Result := '';
end;

function TsgcTraderBroker_Gate.DoIsDefinite(E: Exception): Boolean;
var
  vStatus: Integer;
begin
  // ... a 4xx answer (label and message) was refused; a 5xx, a timeout or a
  // ... lost connection leaves the outcome unknown
  if E is EsgcTraderBrokerHttp then
  begin
    vStatus := EsgcTraderBrokerHttp(E).Status;
    Result := (vStatus >= 400) and (vStatus < 500);
  end
  else
    Result := E is EsgcTraderBroker;
end;

procedure TsgcTraderBroker_Gate.DoPenalize(E: Exception);
begin
  if E is EsgcTraderBrokerHttp then
    PenalizeHttp(EsgcTraderBrokerHttp(E).Status, EsgcTraderBrokerHttp(E)
      .RetryAfterMs);
end;

procedure TsgcTraderBroker_Gate.DoOrderError(const aClientOrderId,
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

procedure TsgcTraderBroker_Gate.DoStartPrivate;
begin
  if not HasCredentials or not FConnected or FPrivateConnected then
    Exit;
  FPrivateConnected := True;
  NotifyPrivateConnected;
  if FUserId <> '' then
  begin
    DoSubscribePrivate(False);
    DoSubscribePrivate(True);
    Exit;
  end;
  if FUserIdPending then
    Exit;
  FUserIdPending := True;
  // ... the futures private payloads start with the numeric user id
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vId: string;
    begin
      vId := sgcTraderGateParseUserId(DoFetchPrivate(aClient,
        'GET ' + CS_PATH_ACCOUNT_DETAIL,
        function(aRest: TsgcHTTP_API_GateIO): string
        begin
          Result := TsgcTraderGateRestClient(aRest)
            .SendPrivate(CS_PATH_ACCOUNT_DETAIL);
        end));
      PostCommand(procedure
        begin
          FUserIdPending := False;
          if vId = '' then
          begin
            ReportMessage(bekError, '',
              'Gate: the account detail has no user id');
            Exit;
          end;
          FUserId := vId;
          if FPrivateConnected and not FPrivSent[False] then
          begin
            DoSubscribePrivate(False);
            DoSubscribePrivate(True);
          end;
        end);
    end, procedure(E: Exception)
    var
      vReason: string;
      vAuth: Boolean;
    begin
      DoPenalize(E);
      vReason := DoErrorText(E);
      vAuth := (E is EsgcTraderBrokerHttp) and
        ((EsgcTraderBrokerHttp(E).Status = 401) or (EsgcTraderBrokerHttp(E)
        .Status = 403));
      PostCommand(procedure
        begin
          FUserIdPending := False;
          if vAuth then
            NotifyAuthFailed('Gate refused the key: ' + vReason)
          else
            ReportMessage(bekError, '', 'Gate account detail: ' + vReason);
        end);
    end));
end;

procedure TsgcTraderBroker_Gate.DoSubscribePrivate(aFutures: Boolean);
var
  vWS: TsgcWS_API_GateIO;
begin
  FPrivSent[aFutures] := True;
  FPendingAcks[aFutures] := CS_SGCTRADER_GATE_PRIVATE_ACKS;
  if Offline or not DoCanWrite(aFutures) then
    Exit;
  vWS := FSinks[aFutures].FWS;
  try
    if aFutures then
    begin
      vWS.SubscribeOrders(CS_SGCTRADER_GATE_ALL, FUserId);
      vWS.SubscribeUserTrades(CS_SGCTRADER_GATE_ALL, FUserId);
      vWS.SubscribePositions(CS_SGCTRADER_GATE_ALL, FUserId);
    end
    else
    begin
      vWS.SubscribeOrders(CS_SGCTRADER_GATE_ALL);
      vWS.SubscribeUserTrades(CS_SGCTRADER_GATE_ALL);
      vWS.SubscribeBalances;
    end;
  except
    on E: Exception do
      ReportMessage(bekError, '', 'Gate private subscribe: ' + E.Message);
  end;
end;

procedure TsgcTraderBroker_Gate.DoPrivateAck(aFutures: Boolean;
const aRoute: TsgcTraderGateRoute);
begin
  if aRoute.Error <> '' then
  begin
    // ... error code 4 "Authentication fail" (WebSocket v4, Error)
    if ContainsText(aRoute.Error, 'auth') then
      NotifyAuthFailed('Gate refused the key on ' + aRoute.ChannelName + ': ' +
        aRoute.Error)
    else
      ReportMessage(bekError, '', 'Gate refused subscribe ' + aRoute.ChannelName
        + ': ' + aRoute.Error);
    Exit;
  end;
  if FPendingAcks[aFutures] > 0 then
    Dec(FPendingAcks[aFutures]);
  DoCheckPrivateReady;
end;

procedure TsgcTraderBroker_Gate.DoCheckPrivateReady;
begin
  if FPrivateReady or not FPrivateConnected or not FPrivSent[False] or
    not FPrivSent[True] or (FPendingAcks[False] > 0) or (FPendingAcks[True] > 0)
  then
    Exit;
  // ... the key signed all six subscribes: starts the reconcile
  FPrivateReady := True;
  NotifyAuthenticated;
  NotifyPrivateReady;
end;

procedure TsgcTraderBroker_Gate.DoPrivateDown;
begin
  FPrivSent[False] := False;
  FPrivSent[True] := False;
  FPendingAcks[False] := 0;
  FPendingAcks[True] := 0;
  if FPrivateConnected or FPrivateReady then
  begin
    FPrivateConnected := False;
    FPrivateReady := False;
    NotifyPrivateDisconnected;
  end;
end;

procedure TsgcTraderBroker_Gate.DoHandlePrivate(aFutures: Boolean;
const aRoute: TsgcTraderGateRoute; const aRaw: string);
var
  vRows: TArray<TsgcTraderGateOrderRow>;
  vFills: TArray<TsgcTraderGateFillRow>;
  vBalances: TArray<TsgcTraderBalance>;
  vMarket: TsgcTraderGateMarket;
  vOrder: TsgcTraderOrder;
  vFill: TsgcTraderFill;
  i: Integer;
begin
  if EndsStr('.orders', aRoute.ChannelName) then
  begin
    vRows := sgcTraderGateParseOrders(aRaw, aFutures);
    for i := 0 to High(vRows) do
      if DoFindNative(aFutures, vRows[i].Native, vMarket) and
        sgcTraderGateMapOrder(vRows[i], vMarket, vOrder) then
        ApplyOrderUpdate(vOrder);
  end
  else if EndsStr('.usertrades', aRoute.ChannelName) then
  begin
    vFills := sgcTraderGateParseFills(aRaw, aFutures);
    for i := 0 to High(vFills) do
      if DoFindNative(aFutures, vFills[i].Native, vMarket) and
        sgcTraderGateMapFill(vFills[i], vMarket, vFill) then
        ApplyFill(vFill);
    if aFutures and (Length(vFills) > 0) then
      DoRefreshFutures;
  end
  else if EndsStr('.balances', aRoute.ChannelName) then
  begin
    // ... futures.balances is not subscribed: the futures account comes
    // ... from the REST refresh
    if not aFutures then
    begin
      vBalances := sgcTraderGateParseSpotBalances(aRaw);
      for i := 0 to High(vBalances) do
        ApplyBalance(vBalances[i]);
    end;
  end
  else if EndsStr('.positions', aRoute.ChannelName) then
    DoRefreshFutures;
end;

procedure TsgcTraderBroker_Gate.DoRefreshFutures;
begin
  if FFuturesRefresh then
    Exit;
  FFuturesRefresh := True;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight, DoWeight],
    procedure(aClient: TObject)
    var
      vRows: TArray<TsgcTraderGatePositionRow>;
      vAccount: TsgcTraderGateFuturesAccount;
    begin
      vRows := sgcTraderGateParsePositions(DoFetchPrivate(aClient,
        'GET ' + CS_PATH_FUTURES_POSITIONS + '?holding=true',
        function(aRest: TsgcHTTP_API_GateIO): string
        begin
          Result := aRest.ListFuturesPositions(True);
        end));
      vAccount := sgcTraderGateParseFuturesAccount(DoFetchPrivate(aClient,
        'GET ' + CS_PATH_FUTURES_ACCOUNTS,
        function(aRest: TsgcHTTP_API_GateIO): string
        begin
          Result := aRest.GetFuturesAccounts;
        end));
      PostCommand(procedure
        var
          vMarket: TsgcTraderGateMarket;
          vPosition: TsgcTraderPosition;
          vSeen: string;
          vHeld: TsgcTraderPosition;
          k: Integer;
        begin
          FFuturesRefresh := False;
          vSeen := '|';
          for k := 0 to High(vRows) do
            if DoFindNative(True, vRows[k].Native, vMarket) and
              sgcTraderGateMapPosition(vRows[k], vMarket, vPosition) then
            begin
              ApplyPosition(vPosition);
              vSeen := vSeen + vPosition.Symbol + '|';
            end;
          // ... a position missing from the holding list is flat now
          for vHeld in Positions do
            if (Pos('|' + vHeld.Symbol + '|', vSeen) = 0) and
              (vHeld.Qty.Sign <> 0) then
            begin
              vPosition := vHeld;
              vPosition.Qty := TsgcTraderDecimal.Zero;
              ApplyPosition(vPosition);
            end;
          if vAccount.Balance.Asset <> '' then
            ApplyBalance(vAccount.Balance);
        end);
    end, procedure(E: Exception)
    var
      vReason: string;
    begin
      DoPenalize(E);
      vReason := DoErrorText(E);
      PostCommand(procedure
        begin
          FFuturesRefresh := False;
          ReportMessage(bekError, '', 'Gate futures refresh: ' + vReason);
        end);
    end));
end;

procedure TsgcTraderBroker_Gate.DoReconcile(aGeneration: Integer);
begin
  EnqueueRest(TsgcTraderRestJob.Create
    ([TsgcTraderRateCost.Create(CS_SGCTRADER_GATE_BUCKET_REST, 5)],
    procedure(aClient: TObject)
    var
      vSpotRows, vFutRows: TArray<TsgcTraderGateOrderRow>;
      vPosRows: TArray<TsgcTraderGatePositionRow>;
      vSpotBalances: TArray<TsgcTraderBalance>;
      vAccount: TsgcTraderGateFuturesAccount;
    begin
      vSpotRows := sgcTraderGateParseOrders(DoFetchPrivate(aClient,
        'GET ' + CS_PATH_SPOT_OPEN_ORDERS,
        function(aRest: TsgcHTTP_API_GateIO): string
        begin
          Result := aRest.GetOpenOrders;
        end), False);
      vFutRows := sgcTraderGateParseOrders(DoFetchPrivate(aClient,
        'GET ' + CS_PATH_FUTURES_ORDERS + '?status=open',
        function(aRest: TsgcHTTP_API_GateIO): string
        begin
          Result := aRest.ListFuturesOrders('open');
        end), True);
      vPosRows := sgcTraderGateParsePositions(DoFetchPrivate(aClient,
        'GET ' + CS_PATH_FUTURES_POSITIONS + '?holding=true',
        function(aRest: TsgcHTTP_API_GateIO): string
        begin
          Result := aRest.ListFuturesPositions(True);
        end));
      vSpotBalances := sgcTraderGateParseSpotBalances(DoFetchPrivate(aClient,
        'GET ' + CS_PATH_SPOT_ACCOUNTS,
        function(aRest: TsgcHTTP_API_GateIO): string
        begin
          Result := aRest.GetSpotAccounts;
        end));
      vAccount := sgcTraderGateParseFuturesAccount(DoFetchPrivate(aClient,
        'GET ' + CS_PATH_FUTURES_ACCOUNTS,
        function(aRest: TsgcHTTP_API_GateIO): string
        begin
          Result := aRest.GetFuturesAccounts;
        end));
      // ... the markets belong to the engine worker: mapped there
      PostCommand(procedure
        var
          vOrders: TArray<TsgcTraderOrder>;
          vPositions: TArray<TsgcTraderPosition>;
          vBalances: TArray<TsgcTraderBalance>;
          vMarket: TsgcTraderGateMarket;
          vOrder: TsgcTraderOrder;
          vPosition: TsgcTraderPosition;
          vDual: Boolean;
          k: Integer;
        begin
          vOrders := nil;
          vPositions := nil;
          for k := 0 to High(vSpotRows) do
            if DoFindNative(False, vSpotRows[k].Native, vMarket) and
              sgcTraderGateMapOrder(vSpotRows[k], vMarket, vOrder) then
              vOrders := vOrders + [vOrder];
          for k := 0 to High(vFutRows) do
            if DoFindNative(True, vFutRows[k].Native, vMarket) and
              sgcTraderGateMapOrder(vFutRows[k], vMarket, vOrder) then
              vOrders := vOrders + [vOrder];
          vDual := vAccount.DualMode;
          for k := 0 to High(vPosRows) do
            if vPosRows[k].Size.Sign <> 0 then
            begin
              if not DoFindNative(True, vPosRows[k].Native, vMarket) then
                Continue;
              if sgcTraderGateMapPosition(vPosRows[k], vMarket, vPosition) then
                vPositions := vPositions + [vPosition]
              else
                vDual := True;
            end;
          vBalances := vSpotBalances;
          if vAccount.Balance.Asset <> '' then
            vBalances := vBalances + [vAccount.Balance];
          if vDual and not FDualMode then
            ReportMessage(bekError, '', 'Gate: the futures account is in ' +
              'dual (hedge) mode. sgcTrader trades one way positions only, ' +
              'so futures orders are refused until the account is switched ' +
              'to single position mode in Gate (the mode is never switched '
              + 'here)');
          FDualMode := vDual;
          CompleteReconcile(aGeneration, True, vOrders, vPositions, vBalances);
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

procedure TsgcTraderBroker_Gate.DoSendOrder(const aOrder: TsgcTraderOrder);
var
  vMarket: TsgcTraderGateMarket;
  vId, vSymbol, vText, vKey, vPath, vNative, vSide, vAmount, vPrice, vTif,
    vType: string;
  vContracts: TsgcTraderDecimal;
  vFutures, vReduce: Boolean;
begin
  // ... raises for an order the venue cannot place: the base rejects it
  if not DoFindMarket(aOrder.Symbol, vMarket) then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aOrder.Symbol);
  if not(aOrder.OrderType in [totMarket, totLimit]) then
    raise EsgcTraderBroker.Create('Gate: only market and limit orders');
  vText := sgcTraderGateClientText(aOrder.ClientOrderId);
  if vText = '' then
    raise EsgcTraderBroker.Create('Gate: the client order id ' +
      aOrder.ClientOrderId + ' breaks the text rules (at most 28 of ' +
      '0-9 A-Z a-z _ - .)');
  vFutures := vMarket.Futures;
  vTif := sgcTraderGateTifText(aOrder);
  vType := '';
  vReduce := False;
  if vFutures then
  begin
    if FDualMode then
      raise EsgcTraderBroker.Create('Gate futures account in dual (hedge) ' +
        'mode: switch it to single position mode in Gate');
    if not sgcTraderGateContracts(aOrder.Qty, vMarket, vContracts) then
      raise EsgcTraderBroker.Create('Gate: the quantity is not a whole ' +
        'number of contracts of ' + vMarket.BaseLot.ToString);
    // ... size in contracts, signed (negative sells), exact text
    vAmount := vContracts.ToString;
    if aOrder.Side = tsSell then
      vAmount := '-' + vAmount;
    // ... a market order is price 0 with tif ioc
    if aOrder.OrderType = totMarket then
      vPrice := '0'
    else
      vPrice := aOrder.Price.ToString;
    vReduce := aOrder.ReduceOnly;
    vPath := CS_PATH_FUTURES_ORDERS;
  end
  else
  begin
    if aOrder.ReduceOnly then
      raise EsgcTraderBroker.Create('Gate spot has no reduce only orders');
    // ... Order.amount of a market buy is the quote amount (APIv4)
    if (aOrder.OrderType = totMarket) and (aOrder.Side = tsBuy) then
      raise EsgcTraderBroker.Create('Gate sizes a spot market buy in the ' +
        'quote currency: use a limit IOC order');
    vAmount := aOrder.Qty.ToString;
    if aOrder.OrderType = totMarket then
    begin
      vPrice := '';
      vType := 'market';
    end
    else
    begin
      vPrice := aOrder.Price.ToString;
      vType := 'limit';
    end;
    vPath := CS_PATH_SPOT_ORDERS;
  end;
  if aOrder.Side = tsBuy then
    vSide := 'buy'
  else
    vSide := 'sell';
  vNative := vMarket.Native;
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  vKey := 'POST ' + vPath + '?text=' + vText;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vRows: TArray<TsgcTraderGateOrderRow>;
      vOrderId: string;
      vTime: Int64;
    begin
      vRows := sgcTraderGateParseOrders(DoFetchPrivate(aClient, vKey,
        function(aRest: TsgcHTTP_API_GateIO): string
        begin
          if vFutures then
            Result := aRest.PlaceFuturesOrder(vNative, vAmount, vPrice, vTif,
              vText, vReduce)
          else
            Result := aRest.PlaceOrder(vNative, vSide, vAmount, vPrice, vType,
              'spot', vTif, vText);
        end), vFutures);
      if Length(vRows) = 0 then
        raise EsgcTraderBroker.Create('the order answer has no order id');
      vOrderId := vRows[0].OrderId;
      vTime := Clock.ServerNow;
      // ... the order channel reports the status and the fills
      PostCommand(procedure
        begin
          ApplyOrderAck(vId, vOrderId, vTime);
        end);
    end, procedure(E: Exception)
    begin
      DoOrderError(vId, vSymbol, E);
    end));
end;

procedure TsgcTraderBroker_Gate.DoSendAmend(const aOrder: TsgcTraderOrder;
const aNewPrice, aNewQty: TsgcTraderDecimal);
var
  vMarket: TsgcTraderGateMarket;
  vId, vSymbol, vNative, vOrderId, vKey, vPrice, vSize: string;
  vContracts: TsgcTraderDecimal;
  vFutures: Boolean;
begin
  if not DoFindMarket(aOrder.Symbol, vMarket) then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aOrder.Symbol);
  if aOrder.ExchangeOrderId = '' then
    raise EsgcTraderBroker.Create('Amend ' + aOrder.ClientOrderId +
      ': the Gate order id is not known yet');
  vFutures := vMarket.Futures;
  vPrice := '';
  vSize := '';
  if (aNewPrice.Sign > 0) and (aNewPrice <> aOrder.Price) then
    vPrice := aNewPrice.ToString;
  if (aNewQty.Sign > 0) and (aNewQty <> aOrder.Qty) then
  begin
    if not sgcTraderGateContracts(aNewQty, vMarket, vContracts) then
      raise EsgcTraderBroker.Create('Gate: the quantity is not a whole ' +
        'number of lots of ' + vMarket.BaseLot.ToString);
    // ... the new total size, filled part included; futures keep the sign
    vSize := vContracts.ToString;
    if vFutures and (aOrder.Side = tsSell) then
      vSize := '-' + vSize;
  end;
  if (vPrice = '') and (vSize = '') then
    raise EsgcTraderBroker.Create('Amend ' + aOrder.ClientOrderId +
      ': nothing to change');
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  vNative := vMarket.Native;
  vOrderId := aOrder.ExchangeOrderId;
  // ... native amend: spot PATCH, futures PUT, the order id stays
  if vFutures then
    vKey := 'PUT ' + CS_PATH_FUTURES_ORDERS + '/' + vOrderId
  else
    vKey := 'PATCH ' + CS_PATH_SPOT_ORDERS + '/' + vOrderId;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vRows: TArray<TsgcTraderGateOrderRow>;
    begin
      vRows := sgcTraderGateParseOrders(DoFetchPrivate(aClient, vKey,
        function(aRest: TsgcHTTP_API_GateIO): string
        begin
          if vFutures then
            Result := aRest.AmendFuturesOrder(vOrderId, vSize, vPrice)
          else
            Result := aRest.AmendOrder(vOrderId, vNative, vSize, vPrice);
        end), vFutures);
      PostCommand(procedure
        var
          vMarket2: TsgcTraderGateMarket;
          vOrder: TsgcTraderOrder;
        begin
          if (Length(vRows) > 0) and DoFindNative(vFutures, vRows[0].Native,
            vMarket2) and sgcTraderGateMapOrder(vRows[0], vMarket2, vOrder) then
          begin
            vOrder.ClientOrderId := vId;
            ApplyOrderUpdate(vOrder);
          end;
          ReportMessage(bekInfo, vSymbol,
            'Amend ' + vId + ': accepted by Gate');
        end);
    end, procedure(E: Exception)
    var
      vReason: string;
      vDefinite: Boolean;
    begin
      DoPenalize(E);
      vReason := DoErrorText(E);
      vDefinite := DoIsDefinite(E);
      PostCommand(procedure
        begin
          if vDefinite then
            ReportMessage(bekError, vSymbol, 'Amend ' + vId + ': ' + vReason)
          else
            ReportMessage(bekInfo, vSymbol,
              'Amend ' + vId + ': status unknown (' + vReason +
              '), the order channel or the next query reports it');
        end);
    end));
end;

procedure TsgcTraderBroker_Gate.DoSendCancel(const aOrder: TsgcTraderOrder);
var
  vMarket: TsgcTraderGateMarket;
  vId, vSymbol, vNative, vRef, vKey: string;
  vFutures: Boolean;
begin
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  if not DoFindMarket(aOrder.Symbol, vMarket) then
  begin
    PostCommand(procedure
      begin
        ApplyCancelReject(vId, 'Unknown instrument ' + vSymbol);
      end);
    Exit;
  end;
  vFutures := vMarket.Futures;
  vNative := vMarket.Native;
  // ... the text works in place of the order id while the order is open
  vRef := aOrder.ExchangeOrderId;
  if vRef = '' then
    vRef := sgcTraderGateClientText(vId);
  if vFutures then
    vKey := 'DELETE ' + CS_PATH_FUTURES_ORDERS + '/' + vRef
  else
    vKey := 'DELETE ' + CS_PATH_SPOT_ORDERS + '/' + vRef + '?currency_pair='
      + vNative;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    begin
      // ... the order channel reports the cancel
      DoFetchPrivate(aClient, vKey, function(aRest: TsgcHTTP_API_GateIO): string
        begin
          if vFutures then
            Result := aRest.CancelFuturesOrder(vRef)
          else
            Result := aRest.CancelOrder(vRef, vNative);
        end);
    end, procedure(E: Exception)
    var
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
      if sgcTraderGateIsUnknownOrder(DoErrorLabel(E)) then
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

procedure TsgcTraderBroker_Gate.DoQueryOrder(const aOrder: TsgcTraderOrder);
begin
  DoQueryByClientId(aOrder, False);
end;

procedure TsgcTraderBroker_Gate.DoCancelUnknown(const aClientOrderId,
  aReason: string);
var
  vOrder: TsgcTraderOrder;
  vPosition: TsgcTraderPosition;
  vFlat: Boolean;
  vText: string;
begin
  // Gate does not know the order as open: it was filled or canceled before
  // the cancel arrived. The order is reconciled by its id or text, the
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
    sgcTraderLog.Warn('Gate', vText);
    ReportMessage(bekInfo, vOrder.Symbol, vText);
  end;
  // back to the open status without a message, the query sets the final one
  ApplyCancelReject(aClientOrderId, '');
  DoQueryByClientId(vOrder, True);
end;

procedure TsgcTraderBroker_Gate.DoCancelNotFound(const aClientOrderId,
  aSymbol: string);
var
  vOrder: TsgcTraderOrder;
begin
  // final so long ago that Gate no longer finds it
  if not Orders.TryGetByClientId(aClientOrderId, vOrder) or
    (vOrder.Status in [tosFilled, tosCanceled, tosRejected, tosExpired]) then
    Exit;
  vOrder.Status := tosCanceled;
  ApplyOrderUpdate(vOrder);
  ReportMessage(bekInfo, aSymbol, 'cancel: ' + aClientOrderId +
    ' already final (not found)');
end;

procedure TsgcTraderBroker_Gate.DoQueryByClientId(const aOrder: TsgcTraderOrder;
aAfterCancel: Boolean);
var
  vMarket: TsgcTraderGateMarket;
  vAfter, vFutures: Boolean;
  vId, vSymbol, vNative, vRef, vKey: string;
begin
  vAfter := aAfterCancel;
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  if not DoFindMarket(aOrder.Symbol, vMarket) then
  begin
    ReportMessage(bekError, vSymbol, 'Query order ' + vId +
      ': unknown instrument');
    Exit;
  end;
  vFutures := vMarket.Futures;
  vNative := vMarket.Native;
  // ... the venue id works at any time; the text only while the order is
  // ... open (spot) or shortly after its end (futures)
  vRef := aOrder.ExchangeOrderId;
  if vRef = '' then
    vRef := sgcTraderGateClientText(vId);
  if vFutures then
    vKey := 'GET ' + CS_PATH_FUTURES_ORDERS + '/' + vRef
  else
    vKey := 'GET ' + CS_PATH_SPOT_ORDERS + '/' + vRef + '?currency_pair='
      + vNative;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vRows: TArray<TsgcTraderGateOrderRow>;
    begin
      vRows := nil;
      try
        vRows := sgcTraderGateParseOrders(DoFetchPrivate(aClient, vKey,
          function(aRest: TsgcHTTP_API_GateIO): string
          begin
            if vFutures then
              Result := aRest.GetFuturesOrder(vRef)
            else
              Result := aRest.GetOrder(vRef, vNative);
          end), vFutures);
      except
        // ... ORDER_NOT_FOUND (or a 404) is a not found
        on E: EsgcTraderBrokerHttp do
          if not(sgcTraderGateIsUnknownOrder(sgcTraderGateErrorLabel(E.Body)) or
            (E.Status = 404)) then
            raise;
      end;
      PostCommand(procedure
        var
          vMarket2: TsgcTraderGateMarket;
          vOrder: TsgcTraderOrder;
        begin
          if (Length(vRows) = 0) or not DoFindNative(vFutures, vRows[0].Native,
            vMarket2) or not sgcTraderGateMapOrder(vRows[0], vMarket2, vOrder)
          then
          begin
            if vAfter then
              DoCancelNotFound(vId, vSymbol)
            else
              ApplyOrderNotFound(vId, 'Not found at Gate');
            Exit;
          end;
          vOrder.ClientOrderId := vId;
          ApplyOrderUpdate(vOrder);
          if vAfter and (vOrder.Status in [tosFilled, tosCanceled, tosRejected,
            tosExpired]) then
            ReportMessage(bekInfo, vSymbol, 'cancel: ' + vId +
              ' already final');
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

procedure TsgcTraderBroker_Gate.DoUpdateLeverage(const aSymbol: string;
aLeverage: Integer; aSetMode: Boolean; aMode: TsgcTraderMarginMode);
var
  vMarket: TsgcTraderGateMarket;
  vSymbol, vNative: string;
begin
  if not DoFindMarket(aSymbol, vMarket) or not vMarket.Futures then
    raise EsgcTraderBroker.Create('Gate: leverage and margin mode apply to ' +
      'perpetuals only');
  vSymbol := aSymbol;
  vNative := vMarket.Native;
  // ... one endpoint sets both: leverage 0 with cross_leverage_limit is
  // ... cross margin, a positive leverage is isolated (APIv4 Position)
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight, DoWeight],
    procedure(aClient: TObject)
    var
      vRows: TArray<TsgcTraderGatePositionRow>;
      vCross: Boolean;
      vLeverage: Integer;
      vLevText, vCrossText: string;
    begin
      vRows := sgcTraderGateParsePositions(DoFetchPrivate(aClient,
        'GET ' + CS_PATH_FUTURES_POSITIONS + '/' + vNative,
        function(aRest: TsgcHTTP_API_GateIO): string
        begin
          Result := aRest.GetFuturesPosition(vNative);
        end));
      vCross := (Length(vRows) > 0) and (vRows[0].Leverage = 0);
      vLeverage := 0;
      if Length(vRows) > 0 then
      begin
        if vCross then
          vLeverage := vRows[0].CrossLimit
        else
          vLeverage := vRows[0].Leverage;
      end;
      if aLeverage > 0 then
        vLeverage := aLeverage;
      if aSetMode then
        vCross := aMode = tmmCross;
      if vLeverage <= 0 then
        raise EsgcTraderBroker.Create('the current leverage is not known');
      if vCross then
      begin
        vLevText := '0';
        vCrossText := IntToStr(vLeverage);
      end
      else
      begin
        vLevText := IntToStr(vLeverage);
        vCrossText := '';
      end;
      vRows := sgcTraderGateParsePositions(DoFetchPrivate(aClient,
        'POST ' + CS_PATH_FUTURES_POSITIONS + '/' + vNative +
        '/leverage?leverage=' + vLevText + '&cross_leverage_limit=' +
        vCrossText, function(aRest: TsgcHTTP_API_GateIO): string
        begin
          Result := aRest.UpdateFuturesPositionLeverage(vNative, vLevText,
            vCrossText);
        end));
      PostCommand(procedure
        var
          vMarket2: TsgcTraderGateMarket;
          vPosition: TsgcTraderPosition;
        begin
          if (Length(vRows) > 0) and (vRows[0].Size.Sign <> 0) and
            DoFindNative(True, vRows[0].Native, vMarket2) and
            sgcTraderGateMapPosition(vRows[0], vMarket2, vPosition) then
            ApplyPosition(vPosition);
          ReportMessage(bekInfo, vSymbol, 'Gate leverage ' + vLevText +
            ', cross limit ' + vCrossText + ' set');
        end);
    end, procedure(E: Exception)
    var
      vReason: string;
    begin
      DoPenalize(E);
      vReason := DoErrorText(E);
      ReportMessage(bekError, vSymbol, 'Leverage: ' + vReason);
    end));
end;

procedure TsgcTraderBroker_Gate.DoSetLeverage(const aSymbol: string;
aLeverage: Integer);
begin
  DoUpdateLeverage(aSymbol, aLeverage, False, tmmCross);
end;

procedure TsgcTraderBroker_Gate.DoSetMarginMode(const aSymbol: string;
aMode: TsgcTraderMarginMode);
begin
  DoUpdateLeverage(aSymbol, 0, True, aMode);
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

function TsgcTraderBroker_Gate.DoDropPublic: Boolean;
begin
  Result := True;
  // ... a replay has no socket: the down item its OnDisconnect pushes
  if Offline then
  begin
    DoSocketPush(CS_SGCTRADER_GATE_CH_SPOT_CONN, CS_SGCTRADER_GATE_CONN_DOWN);
    DoSocketPush(CS_SGCTRADER_GATE_CH_FUTURES_CONN,
      CS_SGCTRADER_GATE_CONN_DOWN);
    Exit;
  end;
  // ... the socket closes under the client and its WatchDog reconnects;
  // ... a connection already down is reconnecting
  if (FSinks[False] <> nil) and (FSinks[False].FClient <> nil) then
    DoDropConnection(FSinks[False].FClient);
  if (FSinks[True] <> nil) and (FSinks[True].FClient <> nil) then
    DoDropConnection(FSinks[True].FClient);
end;

function TsgcTraderBroker_Gate.DoPublicKeepAliveMs: Int64;
begin
  // ... a quiet book stays silent: the pong of the application ping
  // ... reaches the engine
  Result := CS_SGCTRADER_GATE_PING_S * 1000;
end;

end.
