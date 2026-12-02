{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Broker_Bitget;

{$I sgcVer.inc}
{ Bitget adapter, public half: spot, USDT and USDC linear perpetuals of the
  Unified Trading Account (V3) API. One public WebSocket connection
  (wss://ws.bitget.com/v3/ws/public, TsgcWS_API_Bitget with Bitget.UTA)
  carries every market: a subscription names instType, topic and symbol.
  Book topic books (incremental, seq and pseq: bspBitget), publicTrade,
  ticker (mark, index and funding on the perpetuals) and kline; REST
  instruments, candles and the server time through TsgcHTTP_API_Bitget.
  With aTestnet the WebSocket uses the demo host wss://wspap.bitget.com
  (Bitget.Demo). Source: https://www.bitget.com/docs/uta/quick-start

  Private half: a second connection, because the component picks the
  private host (wss://ws.bitget.com/v3/ws/private, wspap with Demo) when it
  holds an api key and sends the login itself on every connect (timestamp
  in seconds). After the login answer the adapter subscribes the topics
  order, fill, position and account (instType UTA); the four acks make the
  private side ready and start the reconcile over REST: unfilled-orders of
  the three categories, current-position of the two futures categories and
  account/assets. Orders go over REST: place-order (clientOid, post_only,
  ioc, fok, reduceOnly), modify-order (native amend, the new total qty),
  cancel-order, order-info by clientOid after a timeout, set-leverage
  (leverage, and the margin mode with it). One way mode only: a hedge mode
  position blocks the perpetual orders. Demo trading (aTestnet) sends the
  paptrading header on the signed requests. }

interface

uses
  System.SysUtils, System.Classes, System.SyncObjs, System.StrUtils,
  System.Generics.Collections,
  // sgc
  sgcWebSocket_Types, sgcTCP_Classes, sgcWebSocket_Classes,
  sgcWebSocket_Classes_Indy, sgcWebSocket, sgcWebSocket_APIs, sgcHTTP_API,
  sgcHTTP_API_Bitget, sgcWebSocket_API_Bitget, sgcTrader_Decimal,
  sgcTrader_Types, sgcTrader_Instruments, sgcTrader_OrderBook,
  sgcTrader_Candles, sgcTrader_RateLimit, sgcTrader_Clock, sgcTrader_Broker,
  sgcTrader_Timeouts,
  sgcTrader_Bitget_Parse;

const
  { clientOid: 1 to 32 letters, digits, dot, colon, slash, underscore or
    hyphen (place-order page) }
  CS_SGCTRADER_BITGET_CLIENT_ID_LEN = 32;
  CS_SGCTRADER_BITGET_BOOK_TOPIC = 'books';
  CS_SGCTRADER_BITGET_BOOK_CAPACITY = 2048;
  { a local limit of the public REST requests (bucket "rest"); the market
    endpoints allow 20 per second and IP }
  CS_SGCTRADER_BITGET_BUCKET_REST = 'rest';
  CS_SGCTRADER_BITGET_REST_PER_WINDOW = 10;
  CS_SGCTRADER_BITGET_REST_WINDOW_MS = 1000;
  CS_SGCTRADER_BITGET_RECONNECT_FIRST_S = 5;
  CS_SGCTRADER_BITGET_RECONNECT_MAX_S = 60;
  { the venue closes a connection after 2 minutes without a ping }
  CS_SGCTRADER_BITGET_PING_S = 25;
  { inbound channels }
  CS_SGCTRADER_BITGET_CH_PUBLIC = 'pub';
  CS_SGCTRADER_BITGET_CH_PUBLIC_CONN = 'pubconn';
  { conn items }
  CS_SGCTRADER_BITGET_CONN_UP = 'up';
  CS_SGCTRADER_BITGET_CONN_DOWN = 'down';
  CS_SGCTRADER_BITGET_CONN_ERROR = 'error ';
  CS_SGCTRADER_BITGET_CONN_CLOSED = 'closed ';
  CS_SGCTRADER_BITGET_NO_HISTORY = 'Candles: no more history';
  CS_SGCTRADER_BITGET_CH_PRIVATE = 'priv';
  CS_SGCTRADER_BITGET_CH_PRIVATE_CONN = 'privconn';
  { the private topics: order, fill, position and account }
  CS_SGCTRADER_BITGET_PRIVATE_TOPICS = 4;

type
  TsgcTraderBroker_Bitget = class(TsgcTraderBroker)
  private type
    TStreamEntry = record
      Symbol: string;
      Native: string;
      InstType: string;
      Stream: TsgcTraderStream;
      Interval: TsgcTraderInterval;
      { the connection holds it (its subscribe was sent) }
      Sent: Boolean;
    end;

    { owns the client and its API component; its socket events reach the
      engine only while its generation is the current one }
    TSink = class
    private
      FBroker: TsgcTraderBroker_Bitget;
      FWS: TsgcWS_API_Bitget;
      FClient: TsgcWebSocketClient;
      FGeneration: Integer;
      { the private connection }
      FPrivate: Boolean;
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
    FSink: TSink;
    FRetired: TsgcTraderRetiredSinks;
    FGen: Integer;
    { engine worker only }
    FUp: Boolean;
    FStreams: TDictionary<string, TStreamEntry>;
    { by sgcTraderBitgetMarketKey (instType and native symbol) }
    FMarkets: TDictionary<string, TsgcTraderBitgetMarket>;
    FBook: TsgcTraderBitgetBookUpdate;
    { private connection; its own generation }
    FPrivSink: TSink;
    FPrivGen: Integer;
    FCredLock: TCriticalSection;
    FApiKey: string;
    FApiSecret: string;
    FPassphrase: string;
    { engine worker only }
    FPrivUp: Boolean;
    FPrivLogged: Boolean;
    FPrivReady: Boolean;
    FPendingAcks: Integer;
    FHedge: Boolean;
    { the last leverage set per symbol: set-leverage carries the margin mode }
    FLeverage: TDictionary<string, Integer>;
    function DoFindNative(const aInstType, aNative: string;
      out aMarket: TsgcTraderBitgetMarket): Boolean;
    function DoFetchPrivate(aClient: TObject; const aKey: string;
      const aCall: TFunc<TsgcHTTP_API_Bitget, string>): string;
    function DoVenueCode(E: Exception): string;
    function DoIsDefinite(E: Exception): Boolean;
    procedure DoPenalize(E: Exception);
    procedure DoOrderError(const aClientOrderId, aSymbol: string; E: Exception);
    procedure DoSubscribePrivate;
    procedure DoPrivateDown;
    procedure DoHedgeMode(aHedge: Boolean);
    procedure DoHandlePrivateConn(const aRaw: string);
    procedure DoHandlePrivate(const aRaw: string);
    procedure DoApplyPrivate(const aMsg: TsgcTraderBitgetPrivate);
    procedure DoQueryByClientId(const aOrder: TsgcTraderOrder;
      aAfterCancel: Boolean);
    procedure DoCancelUnknown(const aClientOrderId, aReason: string);
    procedure DoCancelNotFound(const aClientOrderId, aSymbol: string);
    procedure DoUpdateLeverage(const aSymbol: string; aLeverage: Integer;
      aSetMode: Boolean; aMode: TsgcTraderMarginMode);
    function DoFindMarket(const aSymbol: string;
      out aMarket: TsgcTraderBitgetMarket): Boolean;
    function DoWeight: TsgcTraderRateCost;
    function DoFetch(aClient: TObject; const aKey: string;
      const aCall: TFunc<TsgcHTTP_API_Bitget, string>): string;
    function DoErrorText(E: Exception): string;
    function DoRestError(const aWhat, aSymbol: string): TsgcTraderRestError;
    function DoStreamKey(aStream: TsgcTraderStream; const aSymbol: string;
      aInterval: TsgcTraderInterval): string;
    function DoCreateSink(aPrivate: Boolean): TSink;
    procedure DoRetire;
    procedure DoRetirePrivate;
    procedure DoSocketPush(const aChannel, aRaw: string);
    function DoCanWrite: Boolean;
    procedure DoSendStream(const aEntry: TStreamEntry; aSubscribe: Boolean);
    procedure DoSendAll;
    procedure DoMarkUnsent;
    procedure DoApplyInstruments(const aLists
      : TArray<TsgcTraderBitgetInstruments>);
    procedure DoHandleData(const aRaw: string);
    procedure DoHandleConn(const aRaw: string);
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
    { the key, its secret and the passphrase of the key }
    procedure SetCredentials(const aApiKey, aApiSecret, aPassphrase: string);
    function SupportedOrderKinds: TsgcTraderOrderKinds; override;
  end;

implementation

uses
  // sgc
  sgcWebSocket_Client_Base, sgcTrader_Log;

const
  { longest wait of the destructor for a start or stop thread of a client }
  CS_SGCTRADER_BITGET_QUIESCE_MS = 30000;
  CS_PATH_TIME = '/api/v2/public/time';
  CS_PATH_INSTRUMENTS = '/api/v3/market/instruments';
  CS_PATH_CANDLES = '/api/v3/market/candles';
  CS_PATH_UNFILLED = '/api/v3/trade/unfilled-orders';
  CS_PATH_POSITIONS = '/api/v3/position/current-position';
  CS_PATH_ASSETS = '/api/v3/account/assets';
  CS_PATH_PLACE = '/api/v3/trade/place-order';
  CS_PATH_MODIFY = '/api/v3/trade/modify-order';
  CS_PATH_CANCEL = '/api/v3/trade/cancel-order';
  CS_PATH_ORDER_INFO = '/api/v3/trade/order-info';
  CS_PATH_LEVERAGE = '/api/v3/account/set-leverage';
  { the most unfilled-orders pages read per category (cursor) }
  CS_UNFILLED_PAGES = 20;
  CS_CATEGORIES: array [0 .. 2] of string = (CS_SGCTRADER_BITGET_CAT_SPOT,
    CS_SGCTRADER_BITGET_CAT_USDT, CS_SGCTRADER_BITGET_CAT_USDC);

type
  TsgcTraderBitgetWS = class(TsgcWS_API_Bitget)
  public
    property NotifyEvents;
  end;

  { the signed GET of the unified account endpoints the component has no
    method for: unfilled-orders, current-position and account/assets }
  TsgcTraderBitgetRestClient = class(TsgcHTTP_API_Bitget)
  public
    function SendPrivate(const aPath: string): string;
  end;

  { the client of a sink: TsgcTraderWSClient tracks its start and stop
    requests }
  TsgcTraderBitgetClient = class(TsgcTraderWSClient)
  end;

  TsgcTraderBitgetLevels = array [0 .. $FFFFFF] of TsgcTraderBookLevel;
  PsgcTraderBitgetLevels = ^TsgcTraderBitgetLevels;

procedure DoSetupSocket(aClient: TsgcWebSocketClient; aWS: TsgcWS_API_Bitget;
  aTestnet: Boolean);
begin
  aClient.NotifyEvents := neNoSync;
  aClient.TLSOptions.IOHandler := iohSChannel;
  sgcTraderSetConnectTimeouts(aClient);
  aClient.WatchDog.Interval := CS_SGCTRADER_BITGET_RECONNECT_FIRST_S;
  aClient.WatchDog.MaxInterval := CS_SGCTRADER_BITGET_RECONNECT_MAX_S;
  aClient.WatchDog.Backoff := wdbExponential;
  aClient.WatchDog.BackoffMultiplier := 2;
  aClient.WatchDog.Jitter := 0;
  aClient.WatchDog.Attempts := 0;
  aClient.WatchDog.Enabled := True;
  // ... the component sends the text ping on the heartbeat, the venue
  // ... answers pong
  aClient.HeartBeat.Interval := CS_SGCTRADER_BITGET_PING_S;
  aClient.HeartBeat.Enabled := True;
  // ... NotifyEvents is protected in the component: the subclass publishes it
  TsgcTraderBitgetWS(aWS).NotifyEvents := neNoSync;
  aWS.RawMessages := True;
  aWS.Bitget.Resubscribe := False;
  aWS.Bitget.ApiKey := '';
  aWS.Bitget.ApiSecret := '';
  aWS.Bitget.Passphrase := '';
  aWS.Bitget.UTA := True;
  aWS.Bitget.Demo := aTestnet;
  aWS.Client := aClient;
end;

function TsgcTraderBitgetRestClient.SendPrivate(const aPath: string): string;
begin
  Result := DoHTTP_GET_PRIVATE(aPath);
end;

{ TsgcTraderBroker_Bitget.TSink }

destructor TsgcTraderBroker_Bitget.TSink.Destroy;
begin
  if FClient <> nil then
  begin
    FClient.WatchDog.Enabled := False;
    // ... a start or stop thread may still be queued or connecting
    TsgcTraderWSClient(FClient).WaitIdle(CS_SGCTRADER_BITGET_QUIESCE_MS);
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

function TsgcTraderBroker_Bitget.TSink.DoCurrent: Boolean;
begin
  // ... an aligned Integer read is atomic; each connection has its own
  // ... generation
  if FPrivate then
    Result := FGeneration = FBroker.FPrivGen
  else
    Result := FGeneration = FBroker.FGen;
end;

procedure TsgcTraderBroker_Bitget.TSink.DoPush(aConn: Boolean;
  const aRaw: string);
begin
  if not DoCurrent then
    Exit;
  if FPrivate then
  begin
    if aConn then
      FBroker.DoSocketPush(CS_SGCTRADER_BITGET_CH_PRIVATE_CONN, aRaw)
    else
      FBroker.DoSocketPush(CS_SGCTRADER_BITGET_CH_PRIVATE, aRaw);
  end
  else if aConn then
    FBroker.DoSocketPush(CS_SGCTRADER_BITGET_CH_PUBLIC_CONN, aRaw)
  else
    FBroker.DoSocketPush(CS_SGCTRADER_BITGET_CH_PUBLIC, aRaw);
end;

procedure TsgcTraderBroker_Bitget.TSink.DoStart;
begin
  TsgcTraderWSClient(FClient).Request(True);
end;

procedure TsgcTraderBroker_Bitget.TSink.DoStop;
begin
  TsgcTraderWSClient(FClient).Request(False);
end;

function TsgcTraderBroker_Bitget.TSink.DoStopped: Boolean;
begin
  // ... Active reads the connection pointer of the client, it does not
  // ... touch the socket
  Result := (FClient = nil) or (TsgcTraderWSClient(FClient).Idle and
    not FClient.Active);
end;

procedure TsgcTraderBroker_Bitget.TSink.OnConnect(Connection: TsgcWSConnection);
begin
  if DoCurrent then
    DoPush(True, CS_SGCTRADER_BITGET_CONN_UP)
  else
    // ... a start that ran after the stop of a retired client: close it
    DoStop;
end;

procedure TsgcTraderBroker_Bitget.TSink.OnDisconnect
  (Connection: TsgcWSConnection; Code: Integer);
begin
  DoPush(True, CS_SGCTRADER_BITGET_CONN_DOWN);
end;

procedure TsgcTraderBroker_Bitget.TSink.OnMessage(Connection: TsgcWSConnection;
  const Text: string);
begin
  DoPush(False, Text);
end;

procedure TsgcTraderBroker_Bitget.TSink.OnError(Connection: TsgcWSConnection;
  const Error: string);
begin
  DoPush(True, CS_SGCTRADER_BITGET_CONN_ERROR + Error);
end;

procedure TsgcTraderBroker_Bitget.TSink.OnException
  (Connection: TsgcWSConnection; E: Exception);
begin
  // ... a failed connect arrives here; a graceful close is a disconnect
  DoPush(True, sgcTraderSocketExceptionItem(E, CS_SGCTRADER_BITGET_CONN_ERROR,
    CS_SGCTRADER_BITGET_CONN_CLOSED));
end;

procedure TsgcTraderBroker_Bitget.TSink.OnBeforeWatchDog(Sender: TObject;
  var Handled: Boolean);
begin
  // ... the WatchDog keeps its timer and attempts; its start goes through
  // ... DoStart so the destructor knows about the thread
  Handled := True;
  if DoCurrent and not FClient.Active then
    DoStart;
end;

{ TsgcTraderBroker_Bitget }

constructor TsgcTraderBroker_Bitget.Create(const aBrokerId, aProfile: string;
  const aTimeSource: TsgcTraderTimeSource; aTestnet: Boolean);
begin
  inherited Create(aBrokerId, aProfile, aTimeSource);
  FTestnet := aTestnet;
  // ... native modify-order, demo trading (paptrading header and the wspap
  // ... hosts, no separate testnet), leverage and margin mode of the
  // ... perpetuals
  SetCapabilities([bcSpot, bcLinearPerp, bcAmend, bcDemo, bcLeverage,
    bcMarginMode], CS_SGCTRADER_BITGET_CLIENT_ID_LEN);
  RateLimiter.AddBucket(CS_SGCTRADER_BITGET_BUCKET_REST,
    CS_SGCTRADER_BITGET_REST_PER_WINDOW, CS_SGCTRADER_BITGET_REST_WINDOW_MS);
  FStreams := TDictionary<string, TStreamEntry>.Create;
  FMarkets := TDictionary<string, TsgcTraderBitgetMarket>.Create;
  FRetired := TsgcTraderRetiredSinks.Create;
  FCredLock := TCriticalSection.Create;
  FLeverage := TDictionary<string, Integer>.Create;
  FBook.Init(CS_SGCTRADER_BITGET_BOOK_CAPACITY);
end;

destructor TsgcTraderBroker_Bitget.Destroy;
begin
  inherited;
  // ... Stop (inherited) retires the sinks on the engine worker; a broker
  // ... that was never started may still hold them
  DoRetire;
  DoRetirePrivate;
  FRetired.Free;
  FLeverage.Free;
  FCredLock.Free;
  FMarkets.Free;
  FStreams.Free;
end;

function TsgcTraderBroker_Bitget.DoFindMarket(const aSymbol: string;
  out aMarket: TsgcTraderBitgetMarket): Boolean;
var
  vInstrument: TsgcTraderInstrument;
begin
  Result := Instruments.TryGet(BrokerId, aSymbol, vInstrument) and
    FMarkets.TryGetValue(sgcTraderBitgetMarketKey
    (sgcTraderBitgetInstType(sgcTraderBitgetCategory(vInstrument)),
    vInstrument.NativeSymbol), aMarket);
end;

function TsgcTraderBroker_Bitget.DoWeight: TsgcTraderRateCost;
begin
  Result := TsgcTraderRateCost.Create(CS_SGCTRADER_BITGET_BUCKET_REST, 1);
end;

function TsgcTraderBroker_Bitget.DoFetch(aClient: TObject; const aKey: string;
  const aCall: TFunc<TsgcHTTP_API_Bitget, string>): string;
var
  vCall: TFunc<TsgcHTTP_API_Bitget, string>;
begin
  vCall := aCall;
  Result := FetchRest(aClient, aKey, function(aRestClient: TObject): string
    begin
      try
        Result := vCall(TsgcHTTP_API_Bitget(aRestClient));
      except
        on E: EsgcHTTPAPIProtocolException do
          raise EsgcTraderBrokerHttp.Create(E.ErrorCode, E.RetryAfterMs,
            E.ErrorMessage);
      end;
    end);
end;

function TsgcTraderBroker_Bitget.DoErrorText(E: Exception): string;
begin
  if E is EsgcTraderBrokerHttp then
    Result := 'HTTP ' + IntToStr(EsgcTraderBrokerHttp(E).Status) + ' ' +
      Copy(EsgcTraderBrokerHttp(E).Body, 1, 200)
  else
    Result := E.Message;
end;

function TsgcTraderBroker_Bitget.DoRestError(const aWhat, aSymbol: string)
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

function TsgcTraderBroker_Bitget.DoStreamKey(aStream: TsgcTraderStream;
const aSymbol: string; aInterval: TsgcTraderInterval): string;
begin
  Result := IntToStr(Ord(aStream)) + '|' + aSymbol;
  if aStream = stCandles then
    Result := Result + '|' + IntToStr(Ord(aInterval));
end;

function TsgcTraderBroker_Bitget.DoCreateSink(aPrivate: Boolean): TSink;
var
  vClient: TsgcTraderBitgetClient;
  vWS: TsgcTraderBitgetWS;
begin
  Result := TSink.Create;
  try
    Result.FBroker := Self;
    Result.FPrivate := aPrivate;
    // ... from here on the events of the earlier sinks of this side are
    // ... stale
    if aPrivate then
      Result.FGeneration := TInterlocked.Increment(FPrivGen)
    else
      Result.FGeneration := TInterlocked.Increment(FGen);
    vClient := TsgcTraderBitgetClient.Create(nil);
    Result.FClient := vClient;
    vWS := TsgcTraderBitgetWS.Create(nil);
    Result.FWS := vWS;
    vClient.OnConnect := Result.OnConnect;
    vClient.OnDisconnect := Result.OnDisconnect;
    vClient.OnMessage := Result.OnMessage;
    vClient.OnError := Result.OnError;
    vClient.OnException := Result.OnException;
    vClient.OnBeforeWatchDog := Result.OnBeforeWatchDog;
    DoSetupSocket(vClient, vWS, FTestnet);
    if aPrivate then
    begin
      // ... with an api key the component connects to the private host and
      // ... sends the login on every connect
      FCredLock.Enter;
      try
        vWS.Bitget.ApiKey := FApiKey;
        vWS.Bitget.ApiSecret := FApiSecret;
        vWS.Bitget.Passphrase := FPassphrase;
      finally
        FCredLock.Leave;
      end;
    end;
  except
    Result.Free;
    raise;
  end;
end;

procedure TsgcTraderBroker_Bitget.DoRetirePrivate;
var
  vSink: TSink;
begin
  vSink := FPrivSink;
  if vSink = nil then
    Exit;
  FPrivSink := nil;
  // ... every later event of it is stale
  TInterlocked.Increment(FPrivGen);
  vSink.FClient.WatchDog.Enabled := False;
  vSink.DoStop;
  FRetired.Add(vSink, vSink.DoStopped);
end;

procedure TsgcTraderBroker_Bitget.DoRetire;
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

procedure TsgcTraderBroker_Bitget.DoSocketPush(const aChannel, aRaw: string);
begin
  PushInbound(aChannel, Clock.LocalNow, aRaw, False);
end;

function TsgcTraderBroker_Bitget.DoCanWrite: Boolean;
begin
  Result := FUp and (FSink <> nil);
end;

procedure TsgcTraderBroker_Bitget.DoSendStream(const aEntry: TStreamEntry;
aSubscribe: Boolean);
var
  vWS: TsgcWS_API_Bitget;
  vInterval: string;
begin
  vWS := FSink.FWS;
  case aEntry.Stream of
    stBook:
      if aSubscribe then
        vWS.SubscribeUTAOrderBook(aEntry.Native, CS_SGCTRADER_BITGET_BOOK_TOPIC,
          aEntry.InstType)
      else
        vWS.UnSubscribeUTAOrderBook(aEntry.Native,
          CS_SGCTRADER_BITGET_BOOK_TOPIC, aEntry.InstType);
    stTrades:
      if aSubscribe then
        vWS.SubscribeUTAPublicTrade(aEntry.Native, aEntry.InstType)
      else
        vWS.UnSubscribeUTAPublicTrade(aEntry.Native, aEntry.InstType);
    stTicker:
      if aSubscribe then
        vWS.SubscribeUTATicker(aEntry.Native, aEntry.InstType)
      else
        vWS.UnSubscribeUTATicker(aEntry.Native, aEntry.InstType);
    stCandles:
      begin
        vInterval := sgcTraderBitgetIntervalText(aEntry.Interval);
        if aSubscribe then
          vWS.SubscribeUTACandle(aEntry.Native, vInterval, aEntry.InstType)
        else
          vWS.UnSubscribeUTACandle(aEntry.Native, vInterval, aEntry.InstType);
      end;
  end;
end;

procedure TsgcTraderBroker_Bitget.DoSendAll;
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

procedure TsgcTraderBroker_Bitget.DoMarkUnsent;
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

procedure TsgcTraderBroker_Bitget.DoTick;
begin
  inherited;
  // ... a stopped sink is freed once its stop has completed
  FRetired.Sweep(Clock.LocalNow);
end;

procedure TsgcTraderBroker_Bitget.DoConnectPublic;
begin
  // ... returns at once: every outcome comes back as a conn item
  if FSink = nil then
    FSink := DoCreateSink(False);
  FSink.DoStart;
end;

procedure TsgcTraderBroker_Bitget.DoConnectPrivate;
begin
  // ... returns at once: every outcome comes back as a privconn item
  if not HasCredentials then
    Exit;
  if FPrivSink = nil then
    FPrivSink := DoCreateSink(True);
  FPrivSink.DoStart;
end;

procedure TsgcTraderBroker_Bitget.DoDisconnect;
begin
  DoRetire;
  DoRetirePrivate;
  FUp := False;
  // ... a new connection holds nothing: every stream is sent again
  DoMarkUnsent;
  FPrivUp := False;
  FPrivLogged := False;
  FPrivReady := False;
  FPendingAcks := 0;
end;

procedure TsgcTraderBroker_Bitget.DoSubscribe(const aSymbol: string;
aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vMarket: TsgcTraderBitgetMarket;
  vStream: TsgcTraderStream;
  vEntry: TStreamEntry;
  vKey: string;
begin
  if not DoFindMarket(aSymbol, vMarket) then
    raise EsgcTraderBroker.Create('unknown instrument ' + aSymbol);
  if (stCandles in aStreams) and (sgcTraderBitgetIntervalText(aInterval) = '')
  then
    raise EsgcTraderBroker.Create('Bitget has no candles of this interval');
  for vStream := Low(TsgcTraderStream) to High(TsgcTraderStream) do
  begin
    if not(vStream in aStreams) then
      Continue;
    vKey := DoStreamKey(vStream, aSymbol, aInterval);
    if FStreams.ContainsKey(vKey) then
      Continue;
    vEntry.Symbol := aSymbol;
    vEntry.Native := vMarket.Native;
    vEntry.InstType := vMarket.InstType;
    vEntry.Stream := vStream;
    vEntry.Interval := aInterval;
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

procedure TsgcTraderBroker_Bitget.DoUnsubscribe(const aSymbol: string;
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
    if vEntry.Sent and DoCanWrite then
      DoSendStream(vEntry, False);
  end;
end;

procedure TsgcTraderBroker_Bitget.DoResyncBook(const aSymbol: string);
var
  vEntry: TStreamEntry;
begin
  // ... a stream not sent yet brings its snapshot with its first subscribe
  if not FStreams.TryGetValue(DoStreamKey(stBook, aSymbol, ti1m), vEntry) or
    not vEntry.Sent or not DoCanWrite then
    Exit;
  // ... the venue pushes a new snapshot after a new subscribe
  DoSendStream(vEntry, False);
  DoSendStream(vEntry, True);
end;

function TsgcTraderBroker_Bitget.DoSequencePolicy(const aSymbol: string)
  : TsgcTraderBookSeqPolicy;
begin
  Result := bspBitget;
end;

procedure TsgcTraderBroker_Bitget.DoHandleData(const aRaw: string);
var
  vRoute: TsgcTraderBitgetRoute;
  vMarket: TsgcTraderBitgetMarket;
  vTicker: TsgcTraderTicker;
  vFunding: TsgcTraderFunding;
  vHasFunding: Boolean;
  vTrades: TArray<TsgcTraderTrade>;
  vCandles: TArray<TsgcTraderCandle>;
  vInterval: TsgcTraderInterval;
  i: Integer;
begin
  if not sgcTraderBitgetRoute(aRaw, vRoute) then
  begin
    ReportMessage(bekError, '', 'Bitget: malformed message ' +
      Copy(aRaw, 1, 200));
    Exit;
  end;
  if vRoute.Channel = bchPong then
  begin
    NotifyPublicMessage(0);
    Exit;
  end;
  if vRoute.Channel = bchEvent then
  begin
    if vRoute.Event = 'error' then
      ReportMessage(bekError, '', 'Bitget refused ' + vRoute.Topic + ' ' +
        vRoute.Native + ': ' + vRoute.Code + ' ' + vRoute.Msg);
    Exit;
  end;
  if not FMarkets.TryGetValue(sgcTraderBitgetMarketKey(vRoute.InstType,
    vRoute.Native), vMarket) then
    Exit;
  case vRoute.Channel of
    bchBook:
      if sgcTraderBitgetParseBook(aRaw, vMarket, FBook) then
      begin
        NotifyPublicMessage(FBook.Time);
        ApplyBookDelta(vMarket.Symbol,
          Slice(PsgcTraderBitgetLevels(FBook.Bids)^, FBook.BidCount),
          Slice(PsgcTraderBitgetLevels(FBook.Asks)^, FBook.AskCount),
          FBook.SeqInfo);
      end
      else
        ReportMessage(bekError, vMarket.Symbol, 'Bitget: malformed book ' +
          Copy(aRaw, 1, 200));
    bchTrades:
      if sgcTraderBitgetParseTrades(aRaw, vMarket, vTrades) then
      begin
        for i := 0 to High(vTrades) do
          ApplyTrade(vTrades[i]);
        if Length(vTrades) > 0 then
          NotifyPublicMessage(vTrades[High(vTrades)].Time);
      end
      else
        ReportMessage(bekError, vMarket.Symbol, 'Bitget: malformed trade ' +
          Copy(aRaw, 1, 200));
    bchTicker:
      begin
        if not TryGetTicker(vMarket.Symbol, vTicker) then
          vTicker := Default (TsgcTraderTicker);
        if not TryGetFunding(vMarket.Symbol, vFunding) then
          vFunding := Default (TsgcTraderFunding);
        if sgcTraderBitgetParseTicker(aRaw, vMarket, vTicker, vFunding,
          vHasFunding) then
        begin
          NotifyPublicMessage(vTicker.Time);
          ApplyTicker(vTicker);
          if vHasFunding then
            ApplyFunding(vFunding);
        end;
      end;
    bchCandles:
      if sgcTraderBitgetTryTextToInterval(vRoute.Interval, vInterval) and
        sgcTraderBitgetParseWSCandles(aRaw, vCandles) then
      begin
        NotifyPublicMessage(0);
        for i := 0 to High(vCandles) do
          ApplyCandle(vMarket.Symbol, vInterval, vCandles[i]);
      end;
  end;
end;

procedure TsgcTraderBroker_Bitget.DoHandleConn(const aRaw: string);
begin
  if aRaw = CS_SGCTRADER_BITGET_CONN_UP then
  begin
    if FUp then
      Exit;
    FUp := True;
    DoSendAll;
    NotifyPublicConnected;
  end
  else if aRaw = CS_SGCTRADER_BITGET_CONN_DOWN then
  begin
    // ... a new connection holds nothing: its streams are sent again
    DoMarkUnsent;
    if FUp then
    begin
      FUp := False;
      NotifyPublicDisconnected;
    end;
  end
  else if StartsStr(CS_SGCTRADER_BITGET_CONN_CLOSED, aRaw) then
    sgcTraderLog.Info('Bitget', 'the venue closed the connection, ' + Copy(aRaw,
      Length(CS_SGCTRADER_BITGET_CONN_CLOSED) + 1, MaxInt))
  else if StartsStr(CS_SGCTRADER_BITGET_CONN_ERROR, aRaw) then
    ReportMessage(bekError, '', 'Bitget: ' + Copy(aRaw,
      Length(CS_SGCTRADER_BITGET_CONN_ERROR) + 1, MaxInt));
end;

procedure TsgcTraderBroker_Bitget.DoHandleMessage(const aChannel, aRaw: string;
aRecvMs: Int64);
begin
  if aChannel = CS_SGCTRADER_BITGET_CH_PUBLIC then
    DoHandleData(aRaw)
  else if aChannel = CS_SGCTRADER_BITGET_CH_PUBLIC_CONN then
    DoHandleConn(aRaw)
  else if aChannel = CS_SGCTRADER_BITGET_CH_PRIVATE then
    DoHandlePrivate(aRaw)
  else if aChannel = CS_SGCTRADER_BITGET_CH_PRIVATE_CONN then
    DoHandlePrivateConn(aRaw);
end;

function TsgcTraderBroker_Bitget.DoCreateRestClient: TObject;
var
  vClient: TsgcTraderBitgetRestClient;
begin
  vClient := TsgcTraderBitgetRestClient.Create(nil);
  try
    // SChannel as the WebSocket client: the app ships no OpenSSL libraries
    vClient.TLSOptions.IOHandler := iohSChannel;
    sgcTraderSetRestTimeouts(vClient);
    // ... the public market requests are unsigned; Demo adds the paptrading
    // ... header to the signed requests (the keys must be demo keys)
    vClient.BitgetOptions.Demo := FTestnet;
  except
    vClient.Free;
    raise;
  end;
  Result := vClient;
end;

procedure TsgcTraderBroker_Bitget.DoApplyInstruments(const aLists
  : TArray<TsgcTraderBitgetInstruments>);
var
  vList: TArray<TsgcTraderInstrument>;
  vMarket: TsgcTraderBitgetMarket;
  vSkipped, i, j: Integer;
begin
  FMarkets.Clear;
  vList := nil;
  vSkipped := 0;
  for i := 0 to High(aLists) do
  begin
    Inc(vSkipped, aLists[i].Skipped);
    for j := 0 to High(aLists[i].Items) do
      if vMarket.Init(aLists[i].Items[j]) then
      begin
        FMarkets.AddOrSetValue(sgcTraderBitgetMarketKey(vMarket.InstType,
          vMarket.Native), vMarket);
        vList := vList + [aLists[i].Items[j]];
      end
      else
        Inc(vSkipped);
  end;
  if vSkipped > 0 then
    sgcTraderLog.Info('Bitget', IntToStr(vSkipped) +
      ' markets skipped (stock, metal and commodity tokens, delivery,' +
      ' offline or without steps)');
  ApplyInstruments(vList);
end;

procedure TsgcTraderBroker_Bitget.DoLoadInstruments;
begin
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight, DoWeight, DoWeight, DoWeight],
    procedure(aClient: TObject)
    var
      vSend, vRecv, vServer: Int64;
      vLists: TArray<TsgcTraderBitgetInstruments>;
      vCategory: string;
      i: Integer;
    begin
      vSend := Clock.LocalNow;
      vServer := sgcTraderBitgetParseServerTime(DoFetch(aClient,
        'GET ' + CS_PATH_TIME, function(aRest: TsgcHTTP_API_Bitget): string
        begin
          Result := aRest.GetServerTime;
        end));
      vRecv := Clock.LocalNow;
      NotifyServerTime(vSend, vServer, vRecv);
      SetLength(vLists, Length(CS_CATEGORIES));
      for i := 0 to High(CS_CATEGORIES) do
      begin
        vCategory := CS_CATEGORIES[i];
        vLists[i] := sgcTraderBitgetParseInstruments(DoFetch(aClient,
          'GET ' + CS_PATH_INSTRUMENTS + '?category=' + vCategory,
          function(aRest: TsgcHTTP_API_Bitget): string
          begin
            Result := aRest.GetUTAInstruments(vCategory);
          end), vCategory, BrokerId);
      end;
      PostCommand(procedure
        begin
          DoApplyInstruments(vLists);
        end);
    end, DoRestError('Load instruments', '')));
end;

procedure TsgcTraderBroker_Bitget.DoRequestCandles(const aSymbol: string;
aInterval: TsgcTraderInterval; aEndTime: Int64; aCount: Integer);
var
  vMarket: TsgcTraderBitgetMarket;
  vSymbol, vText, vNative, vCategory, vKey: string;
  vCount: Integer;
  vIntervalMs: Int64;
begin
  if aCount <= 0 then
    Exit;
  if not DoFindMarket(aSymbol, vMarket) then
  begin
    ReportMessage(bekError, aSymbol, 'Candles: unknown instrument');
    Exit;
  end;
  vText := sgcTraderBitgetIntervalText(aInterval);
  if vText = '' then
  begin
    ReportMessage(bekError, aSymbol, 'Candles: unknown interval');
    Exit;
  end;
  vNative := vMarket.Native;
  vCategory := vMarket.Category;
  vSymbol := aSymbol;
  vIntervalMs := sgcTraderIntervalMs(aInterval);
  vCount := aCount;
  if vCount > CS_SGCTRADER_BITGET_CANDLES_MAX then
    vCount := CS_SGCTRADER_BITGET_CANDLES_MAX;
  // ... paging back: endTime keeps the bars that open at or before it
  // ... (live 2026-11-27); /market/candles reaches about 30 days of 1m bars,
  // ... older pages answer no bars
  vKey := 'GET ' + CS_PATH_CANDLES + '?category=' + vCategory + '&symbol=' +
    vNative + '&interval=' + vText;
  if aEndTime > 0 then
    vKey := vKey + '&endTime=' + IntToStr(aEndTime);
  vKey := vKey + '&limit=' + IntToStr(vCount);
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vAll, vCandles: TArray<TsgcTraderCandle>;
      vBody: string;
      i: Integer;
    begin
      vBody := DoFetch(aClient, vKey,
        function(aRest: TsgcHTTP_API_Bitget): string
        begin
          Result := aRest.GetUTACandles(vNative, vText, vCategory, 0,
            aEndTime, vCount);
        end);
      vAll := sgcTraderBitgetParseCandles(vBody, vIntervalMs, Clock.LocalNow);
      vCandles := nil;
      for i := 0 to High(vAll) do
        if (aEndTime <= 0) or (vAll[i].OpenTime <= aEndTime) then
          vCandles := vCandles + [vAll[i]];
      if Length(vCandles) > vCount then
        vCandles := Copy(vCandles, Length(vCandles) - vCount, vCount);
      if Length(vCandles) = 0 then
      begin
        ReportMessage(bekInfo, vSymbol, CS_SGCTRADER_BITGET_NO_HISTORY);
        Exit;
      end;
      PostCommand(procedure
        begin
          ApplyCandleHistory(vSymbol, aInterval, vCandles);
        end);
    end, DoRestError('Candles', aSymbol)));
end;

procedure TsgcTraderBroker_Bitget.DoReconcile(aGeneration: Integer);
begin
  EnqueueRest(TsgcTraderRestJob.Create
    ([TsgcTraderRateCost.Create(CS_SGCTRADER_BITGET_BUCKET_REST, 6)],
    procedure(aClient: TObject)
    var
      vRows, vPage: TArray<TsgcTraderBitgetOrderRow>;
      vPosRows: TArray<TsgcTraderBitgetPositionRow>;
      vBalances: TArray<TsgcTraderBalance>;
      vCategory, vCursor, vPath: string;
      vPages: Integer;
    begin
      vRows := nil;
      vPosRows := nil;
      for vCategory in CS_CATEGORIES do
      begin
        vCursor := '';
        vPages := 0;
        repeat
          vPath := CS_PATH_UNFILLED + '?category=' + vCategory;
          if vCursor <> '' then
            vPath := vPath + '&cursor=' + vCursor;
          vPage := sgcTraderBitgetParseOrderList(DoFetchPrivate(aClient,
            'GET ' + vPath, function(aRest: TsgcHTTP_API_Bitget): string
            begin
              Result := TsgcTraderBitgetRestClient(aRest).SendPrivate(vPath);
            end), vCursor);
          vRows := vRows + vPage;
          Inc(vPages);
        until (vCursor = '') or (Length(vPage) = 0) or
          (vPages >= CS_UNFILLED_PAGES);
        if vCategory <> CS_SGCTRADER_BITGET_CAT_SPOT then
        begin
          vPath := CS_PATH_POSITIONS + '?category=' + vCategory;
          vPosRows := vPosRows + sgcTraderBitgetParsePositions
            (DoFetchPrivate(aClient, 'GET ' + vPath,
            function(aRest: TsgcHTTP_API_Bitget): string
            begin
              Result := TsgcTraderBitgetRestClient(aRest).SendPrivate(vPath);
            end));
        end;
      end;
      vBalances := sgcTraderBitgetParseAssets(DoFetchPrivate(aClient,
        'GET ' + CS_PATH_ASSETS, function(aRest: TsgcHTTP_API_Bitget): string
        begin
          Result := TsgcTraderBitgetRestClient(aRest)
            .SendPrivate(CS_PATH_ASSETS);
        end));
      // ... the markets belong to the engine worker: mapped there
      PostCommand(procedure
        var
          vOrders: TArray<TsgcTraderOrder>;
          vPositions: TArray<TsgcTraderPosition>;
          vMarket: TsgcTraderBitgetMarket;
          vOrder: TsgcTraderOrder;
          vPosition: TsgcTraderPosition;
          vHedge: Boolean;
          j: Integer;
        begin
          vOrders := nil;
          vPositions := nil;
          vHedge := False;
          for j := 0 to High(vRows) do
            if DoFindNative(vRows[j].InstType, vRows[j].Native, vMarket) and
              sgcTraderBitgetMapOrder(vRows[j], vMarket, vOrder) then
              vOrders := vOrders + [vOrder];
          for j := 0 to High(vPosRows) do
            if (vPosRows[j].Size.Sign <> 0) and
              DoFindNative(vPosRows[j].InstType, vPosRows[j].Native, vMarket)
            then
            begin
              if sgcTraderBitgetMapPosition(vPosRows[j], vMarket, vPosition)
              then
                vPositions := vPositions + [vPosition]
              else
                vHedge := True;
            end;
          DoHedgeMode(vHedge);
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

procedure TsgcTraderBroker_Bitget.DoSendOrder(const aOrder: TsgcTraderOrder);
var
  vMarket: TsgcTraderBitgetMarket;
  vId, vSymbol, vNative, vCategory, vSide, vType, vTif, vQty, vPrice,
    vKey: string;
  vReduce: Boolean;
begin
  // ... raises for an order the venue cannot place: the base rejects it
  if not DoFindMarket(aOrder.Symbol, vMarket) then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aOrder.Symbol);
  if not(aOrder.OrderType in [totMarket, totLimit]) then
    raise EsgcTraderBroker.Create('Bitget: only market and limit orders');
  if not sgcTraderBitgetClientOidValid(aOrder.ClientOrderId) then
    raise EsgcTraderBroker.Create('Bitget: the client order id ' +
      aOrder.ClientOrderId + ' breaks the clientOid rules (1 to 32 of ' +
      'letters, digits and . : / _ -)');
  if vMarket.Futures then
  begin
    if FHedge then
      raise EsgcTraderBroker.Create('Bitget account in hedge mode: switch ' +
        'it to one way mode in Bitget');
  end
  else
  begin
    if aOrder.ReduceOnly then
      raise EsgcTraderBroker.Create('Bitget spot has no reduce only orders');
    // ... qty of a spot market buy is the quote amount (place-order)
    if (aOrder.OrderType = totMarket) and (aOrder.Side = tsBuy) then
      raise EsgcTraderBroker.Create('Bitget sizes a spot market buy in the ' +
        'quote coin: use a limit IOC order');
  end;
  if aOrder.OrderType = totMarket then
  begin
    vType := 'market';
    vPrice := '';
  end
  else
  begin
    vType := 'limit';
    vPrice := aOrder.Price.ToString;
  end;
  vTif := sgcTraderBitgetTifText(aOrder);
  if aOrder.Side = tsBuy then
    vSide := 'buy'
  else
    vSide := 'sell';
  // ... base units on spot and on the USDT and USDC perpetuals, exact text
  vQty := aOrder.Qty.ToString;
  vReduce := aOrder.ReduceOnly;
  vNative := vMarket.Native;
  vCategory := vMarket.Category;
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  vKey := 'POST ' + CS_PATH_PLACE + '?clientOid=' + vId;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vOrderId: string;
      vTime: Int64;
    begin
      vOrderId := sgcTraderBitgetParseOrderAck(DoFetchPrivate(aClient, vKey,
        function(aRest: TsgcHTTP_API_Bitget): string
        begin
          // ... one way mode: no posSide; the margin mode is the account's
          Result := aRest.PlaceUTAOrder(vNative, vSide, vType, vTif, vQty,
            vCategory, vPrice, vId, vReduce);
        end));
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

procedure TsgcTraderBroker_Bitget.DoSendCancel(const aOrder: TsgcTraderOrder);
var
  vMarket: TsgcTraderBitgetMarket;
  vId, vSymbol, vCategory, vOrderId, vKey: string;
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
  vCategory := vMarket.Category;
  // ... orderId once known, the clientOid while the ack is pending
  vOrderId := aOrder.ExchangeOrderId;
  vKey := 'POST ' + CS_PATH_CANCEL + '?clientOid=' + vId;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    begin
      // ... the order channel reports the cancel
      sgcTraderBitgetParseOrderAck(DoFetchPrivate(aClient, vKey,
        function(aRest: TsgcHTTP_API_Bitget): string
        begin
          if vOrderId <> '' then
            Result := aRest.CancelUTAOrder(vOrderId, vCategory)
          else
            Result := aRest.CancelUTAOrder('', vCategory, vId);
        end));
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
      if sgcTraderBitgetIsUnknownOrder(DoVenueCode(E)) then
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

procedure TsgcTraderBroker_Bitget.DoQueryOrder(const aOrder: TsgcTraderOrder);
begin
  DoQueryByClientId(aOrder, False);
end;

procedure TsgcTraderBroker_Bitget.SetCredentials(const aApiKey, aApiSecret,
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
  // ... Bitget signs with the passphrase of the key too
  HasCredentials := (aApiKey <> '') and (aApiSecret <> '') and
    (aPassphrase <> '');
end;

function TsgcTraderBroker_Bitget.SupportedOrderKinds: TsgcTraderOrderKinds;
begin
  // ... stops and take profits are strategy orders at Bitget (not in this
  // ... adapter); post only is timeInForce post_only
  Result := [tokMarket, tokLimit, tokLimitMaker];
end;

function TsgcTraderBroker_Bitget.DoFindNative(const aInstType, aNative: string;
out aMarket: TsgcTraderBitgetMarket): Boolean;
begin
  Result := FMarkets.TryGetValue(sgcTraderBitgetMarketKey(aInstType,
    aNative), aMarket);
end;

function TsgcTraderBroker_Bitget.DoFetchPrivate(aClient: TObject;
const aKey: string; const aCall: TFunc<TsgcHTTP_API_Bitget, string>): string;
var
  vCall: TFunc<TsgcHTTP_API_Bitget, string>;
begin
  vCall := aCall;
  Result := DoFetch(aClient, aKey, function(aRest: TsgcHTTP_API_Bitget): string
    begin
      FCredLock.Enter;
      try
        aRest.BitgetOptions.ApiKey := FApiKey;
        aRest.BitgetOptions.ApiSecret := FApiSecret;
        aRest.BitgetOptions.Passphrase := FPassphrase;
      finally
        FCredLock.Leave;
      end;
      Result := vCall(aRest);
    end);
end;

function TsgcTraderBroker_Bitget.DoVenueCode(E: Exception): string;
var
  vText: string;
  vPos: Integer;
begin
  Result := '';
  if E is EsgcTraderBrokerHttp then
    Result := sgcTraderBitgetErrorCode(EsgcTraderBrokerHttp(E).Body)
  else if E is EsgcTraderBitgetVenue then
  begin
    // ... "Bitget: <code>: <msg>"
    vText := E.Message;
    if StartsStr('Bitget: ', vText) then
      vText := Copy(vText, 9, MaxInt);
    vPos := Pos(':', vText);
    if vPos > 1 then
      Result := Copy(vText, 1, vPos - 1);
  end;
end;

function TsgcTraderBroker_Bitget.DoIsDefinite(E: Exception): Boolean;
var
  vStatus: Integer;
begin
  // ... a 4xx answer or a venue code refused the request; a 5xx, a timeout
  // ... (40010 Request timed out) or a lost connection leaves it unknown
  if E is EsgcTraderBrokerHttp then
  begin
    vStatus := EsgcTraderBrokerHttp(E).Status;
    Result := (vStatus >= 400) and (vStatus < 500) and
      (DoVenueCode(E) <> '40010');
  end
  else if E is EsgcTraderBitgetVenue then
    Result := DoVenueCode(E) <> '40010'
  else
    Result := E is EsgcTraderBroker;
end;

procedure TsgcTraderBroker_Bitget.DoPenalize(E: Exception);
begin
  if E is EsgcTraderBrokerHttp then
    PenalizeHttp(EsgcTraderBrokerHttp(E).Status, EsgcTraderBrokerHttp(E)
      .RetryAfterMs);
end;

procedure TsgcTraderBroker_Bitget.DoOrderError(const aClientOrderId,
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

procedure TsgcTraderBroker_Bitget.DoSubscribePrivate;
var
  vWS: TsgcWS_API_Bitget;
begin
  FPendingAcks := CS_SGCTRADER_BITGET_PRIVATE_TOPICS;
  if Offline or (FPrivSink = nil) then
    Exit;
  vWS := FPrivSink.FWS;
  try
    vWS.SubscribeUTAOrders;
    vWS.SubscribeUTAFills;
    vWS.SubscribeUTAPositions;
    vWS.SubscribeUTAAccount;
  except
    on E: Exception do
      ReportMessage(bekError, '', 'Bitget private subscribe: ' + E.Message);
  end;
end;

procedure TsgcTraderBroker_Bitget.DoPrivateDown;
var
  vWas: Boolean;
begin
  vWas := FPrivUp or FPrivReady;
  FPrivUp := False;
  FPrivLogged := False;
  FPrivReady := False;
  FPendingAcks := 0;
  if vWas then
    NotifyPrivateDisconnected;
end;

procedure TsgcTraderBroker_Bitget.DoHedgeMode(aHedge: Boolean);
begin
  if aHedge and not FHedge then
    ReportMessage(bekError, '', 'Bitget: the account holds hedge mode ' +
      'positions. sgcTrader trades one way positions only, so perpetual ' +
      'orders are refused until the account is switched to one way mode in ' +
      'Bitget (the mode is never switched here)');
  FHedge := aHedge;
end;

procedure TsgcTraderBroker_Bitget.DoHandlePrivateConn(const aRaw: string);
begin
  if aRaw = CS_SGCTRADER_BITGET_CONN_UP then
  begin
    if FPrivUp then
      Exit;
    FPrivUp := True;
    FPrivLogged := False;
    FPrivReady := False;
    FPendingAcks := 0;
    // ... the component sends the login; the topics follow its answer
    NotifyPrivateConnected;
  end
  else if aRaw = CS_SGCTRADER_BITGET_CONN_DOWN then
    DoPrivateDown
  else if StartsStr(CS_SGCTRADER_BITGET_CONN_CLOSED, aRaw) then
    sgcTraderLog.Info('Bitget', 'the venue closed the private connection, ' +
      Copy(aRaw, Length(CS_SGCTRADER_BITGET_CONN_CLOSED) + 1, MaxInt))
  else if StartsStr(CS_SGCTRADER_BITGET_CONN_ERROR, aRaw) then
    ReportMessage(bekError, '', 'Bitget private: ' + Copy(aRaw,
      Length(CS_SGCTRADER_BITGET_CONN_ERROR) + 1, MaxInt));
end;

procedure TsgcTraderBroker_Bitget.DoHandlePrivate(const aRaw: string);
var
  vMsg: TsgcTraderBitgetPrivate;
begin
  if not sgcTraderBitgetParsePrivate(aRaw, vMsg) then
    Exit;
  case vMsg.Kind of
    bpkLogin:
      if vMsg.Code = '0' then
      begin
        FPrivLogged := True;
        DoSubscribePrivate;
      end
      else
        NotifyAuthFailed('Bitget refused the login: ' + vMsg.Code + ' ' +
          vMsg.Msg);
    bpkError:
      // ... 30005 and the other login errors; the venue then disconnects
      if not FPrivLogged then
        NotifyAuthFailed('Bitget refused the login: ' + vMsg.Code + ' '
          + vMsg.Msg)
      else
        ReportMessage(bekError, '', 'Bitget private: ' + vMsg.Code + ' ' +
          vMsg.Msg);
    bpkSubscribe:
      begin
        if FPendingAcks > 0 then
          Dec(FPendingAcks);
        if FPrivLogged and not FPrivReady and (FPendingAcks = 0) then
        begin
          // ... the four topics are live: starts the reconcile
          FPrivReady := True;
          NotifyAuthenticated;
          NotifyPrivateReady;
        end;
      end;
    bpkOrder, bpkFill, bpkPosition, bpkAccount:
      DoApplyPrivate(vMsg);
  end;
end;

procedure TsgcTraderBroker_Bitget.DoApplyPrivate
  (const aMsg: TsgcTraderBitgetPrivate);
var
  vMarket: TsgcTraderBitgetMarket;
  vOrder: TsgcTraderOrder;
  vFill: TsgcTraderFill;
  vPosition: TsgcTraderPosition;
  i: Integer;
begin
  for i := 0 to High(aMsg.Orders) do
    if DoFindNative(aMsg.Orders[i].InstType, aMsg.Orders[i].Native, vMarket) and
      sgcTraderBitgetMapOrder(aMsg.Orders[i], vMarket, vOrder) then
      ApplyOrderUpdate(vOrder);
  for i := 0 to High(aMsg.Fills) do
    if DoFindNative(aMsg.Fills[i].InstType, aMsg.Fills[i].Native, vMarket) and
      sgcTraderBitgetMapFill(aMsg.Fills[i], vMarket, vFill) then
      ApplyFill(vFill);
  for i := 0 to High(aMsg.Positions) do
    if DoFindNative(aMsg.Positions[i].InstType, aMsg.Positions[i].Native,
      vMarket) then
    begin
      if sgcTraderBitgetMapPosition(aMsg.Positions[i], vMarket, vPosition) then
        ApplyPosition(vPosition)
      else
        DoHedgeMode(True);
    end;
  for i := 0 to High(aMsg.Balances) do
    ApplyBalance(aMsg.Balances[i]);
end;

procedure TsgcTraderBroker_Bitget.DoSendAmend(const aOrder: TsgcTraderOrder;
const aNewPrice, aNewQty: TsgcTraderDecimal);
var
  vMarket: TsgcTraderBitgetMarket;
  vId, vSymbol, vNative, vCategory, vOrderId, vKey, vPrice, vQty: string;
begin
  if not DoFindMarket(aOrder.Symbol, vMarket) then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aOrder.Symbol);
  vPrice := '';
  vQty := '';
  if (aNewPrice.Sign > 0) and (aNewPrice <> aOrder.Price) then
    vPrice := aNewPrice.ToString;
  // ... the new total quantity, filled part included (modify-order qty)
  if (aNewQty.Sign > 0) and (aNewQty <> aOrder.Qty) then
    vQty := aNewQty.ToString;
  if (vPrice = '') and (vQty = '') then
    raise EsgcTraderBroker.Create('Amend ' + aOrder.ClientOrderId +
      ': nothing to change');
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  vNative := vMarket.Native;
  vCategory := vMarket.Category;
  vOrderId := aOrder.ExchangeOrderId;
  vKey := 'POST ' + CS_PATH_MODIFY + '?clientOid=' + vId;
  // ... native amend by orderId, by clientOid while the ack is pending
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vAckId: string;
    begin
      vAckId := sgcTraderBitgetParseOrderAck(DoFetchPrivate(aClient, vKey,
        function(aRest: TsgcHTTP_API_Bitget): string
        begin
          if vOrderId <> '' then
            Result := aRest.ModifyUTAOrder(vNative, vOrderId, vCategory,
              vQty, vPrice)
          else
            Result := aRest.ModifyUTAOrder(vNative, '', vCategory, vQty,
              vPrice, vId);
        end));
      // ... the order channel reports the new price and size
      PostCommand(procedure
        begin
          ReportMessage(bekInfo, vSymbol,
            'Amend ' + vId + ': accepted by Bitget (order ' + vAckId + ')');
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

procedure TsgcTraderBroker_Bitget.DoCancelUnknown(const aClientOrderId,
  aReason: string);
var
  vOrder: TsgcTraderOrder;
  vPosition: TsgcTraderPosition;
  vFlat: Boolean;
  vText: string;
begin
  // Bitget does not know the order as open: it was filled or canceled
  // before the cancel arrived. The order is reconciled by its clientOid,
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
    sgcTraderLog.Warn('Bitget', vText);
    ReportMessage(bekInfo, vOrder.Symbol, vText);
  end;
  // back to the open status without a message, the query sets the final one
  ApplyCancelReject(aClientOrderId, '');
  DoQueryByClientId(vOrder, True);
end;

procedure TsgcTraderBroker_Bitget.DoCancelNotFound(const aClientOrderId,
  aSymbol: string);
var
  vOrder: TsgcTraderOrder;
begin
  // final so long ago that Bitget no longer finds it
  if not Orders.TryGetByClientId(aClientOrderId, vOrder) or
    (vOrder.Status in [tosFilled, tosCanceled, tosRejected, tosExpired]) then
    Exit;
  vOrder.Status := tosCanceled;
  ApplyOrderUpdate(vOrder);
  ReportMessage(bekInfo, aSymbol, 'cancel: ' + aClientOrderId +
    ' already final (not found)');
end;

procedure TsgcTraderBroker_Bitget.DoQueryByClientId(const aOrder
  : TsgcTraderOrder; aAfterCancel: Boolean);
var
  vAfter: Boolean;
  vId, vSymbol, vKey: string;
begin
  vAfter := aAfterCancel;
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  // ... order-info takes the clientOid alone (no category), any time
  vKey := 'GET ' + CS_PATH_ORDER_INFO + '?clientOid=' + vId;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vRow: TsgcTraderBitgetOrderRow;
      vFound: Boolean;
    begin
      vFound := False;
      try
        vFound := sgcTraderBitgetParseOrderInfo(DoFetchPrivate(aClient, vKey,
          function(aRest: TsgcHTTP_API_Bitget): string
          begin
            Result := aRest.GetUTAOrderInfo('', vId);
          end), vRow);
      except
        // ... an order does not exist code is a not found
        on E: EsgcTraderBrokerHttp do
          if not sgcTraderBitgetIsUnknownOrder(sgcTraderBitgetErrorCode(E.Body))
          then
            raise;
        on E: EsgcTraderBitgetVenue do
          if not sgcTraderBitgetIsUnknownOrder(DoVenueCode(E)) then
            raise;
      end;
      PostCommand(procedure
        var
          vMarket: TsgcTraderBitgetMarket;
          vOrder: TsgcTraderOrder;
        begin
          if not vFound or not DoFindNative(vRow.InstType, vRow.Native,
            vMarket) or not sgcTraderBitgetMapOrder(vRow, vMarket, vOrder) then
          begin
            if vAfter then
              DoCancelNotFound(vId, vSymbol)
            else
              ApplyOrderNotFound(vId, 'Not found at Bitget');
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

procedure TsgcTraderBroker_Bitget.DoUpdateLeverage(const aSymbol: string;
aLeverage: Integer; aSetMode: Boolean; aMode: TsgcTraderMarginMode);
var
  vMarket: TsgcTraderBitgetMarket;
  vPosition: TsgcTraderPosition;
  vSymbol, vNative, vCategory, vLevText, vMode, vKey: string;
  vLeverage: Integer;
begin
  if not DoFindMarket(aSymbol, vMarket) or not vMarket.Futures then
    raise EsgcTraderBroker.Create('Bitget: leverage and margin mode apply ' +
      'to perpetuals only');
  vLeverage := aLeverage;
  if vLeverage <= 0 then
  begin
    // ... set-leverage carries the margin mode: the leverage of the
    // ... position, else the last one set here
    for vPosition in Positions do
      if (vPosition.Symbol = aSymbol) and (vPosition.Leverage > 0) then
        vLeverage := vPosition.Leverage;
    if (vLeverage <= 0) and not FLeverage.TryGetValue(aSymbol, vLeverage) then
      raise EsgcTraderBroker.Create('Bitget: set the leverage of ' + aSymbol +
        ' first, the margin mode travels with it');
  end;
  vMode := '';
  if aSetMode then
  begin
    if aMode = tmmIsolated then
      vMode := 'isolated'
    else
      vMode := 'crossed';
  end;
  vSymbol := aSymbol;
  vNative := vMarket.Native;
  vCategory := vMarket.Category;
  vLevText := IntToStr(vLeverage);
  vKey := 'POST ' + CS_PATH_LEVERAGE + '?symbol=' + vNative + '&leverage=' +
    vLevText + '&marginMode=' + vMode;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vError: string;
    begin
      vError := sgcTraderBitgetRestError(DoFetchPrivate(aClient, vKey,
        function(aRest: TsgcHTTP_API_Bitget): string
        begin
          Result := aRest.SetUTALeverage(vNative, vLevText, vCategory, vMode);
        end));
      if vError <> '' then
        raise EsgcTraderBitgetVenue.Create('Bitget: ' + vError);
      PostCommand(procedure
        begin
          FLeverage.AddOrSetValue(vSymbol, StrToInt(vLevText));
          if vMode <> '' then
            ReportMessage(bekInfo, vSymbol, 'Bitget leverage ' + vLevText +
              ', margin mode ' + vMode + ' set')
          else
            ReportMessage(bekInfo, vSymbol, 'Bitget leverage ' + vLevText
              + ' set');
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

procedure TsgcTraderBroker_Bitget.DoSetLeverage(const aSymbol: string;
aLeverage: Integer);
begin
  DoUpdateLeverage(aSymbol, aLeverage, False, tmmCross);
end;

procedure TsgcTraderBroker_Bitget.DoSetMarginMode(const aSymbol: string;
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

function TsgcTraderBroker_Bitget.DoDropPublic: Boolean;
begin
  Result := True;
  // ... a replay has no socket: the down item its OnDisconnect pushes
  if Offline then
  begin
    DoSocketPush(CS_SGCTRADER_BITGET_CH_PUBLIC_CONN,
      CS_SGCTRADER_BITGET_CONN_DOWN);
    Exit;
  end;
  // ... the socket closes under the client and its WatchDog reconnects;
  // ... a connection already down is reconnecting
  if (FSink <> nil) and (FSink.FClient <> nil) then
    DoDropConnection(FSink.FClient);
end;

function TsgcTraderBroker_Bitget.DoPublicKeepAliveMs: Int64;
begin
  // ... a quiet book stays silent: the pong of the ping of the client
  // ... reaches the engine
  Result := CS_SGCTRADER_BITGET_PING_S * 1000;
end;

end.
