{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Broker_KrakenFutures;

{$I sgcVer.inc}
{ Kraken Futures adapter, public half: linear multi collateral perpetuals
  (PF_). Market data comes from the Kraken Unified WebSocket
  (wss://uws.kraken.com/v2/public, TsgcWS_API_Kraken_V2 with Kraken.Endpoint
  kepUnified and Kraken.AssetClass kacDerivatives), which replaces the
  Derivatives WebSocket v1 that Kraken retires on 2027-03-01
  (https://docs.kraken.com/exchange/api-reference/unified-websocket). The
  unified socket speaks the Spot WS v2 format: the book, trade, ticker and
  ohlc messages are read with sgcTrader_Kraken_Parse and the book follows
  bspKrakenV2 (snapshot on subscribe, no sequence, CRC32 of the top 10
  levels after every update, a mismatch resubscribes).

  The unified ticker has no funding or mark price: the public REST v3
  /tickers is read when the instruments load and then every minute
  (ApplyFunding). Instruments come from REST v3 /instruments, candle
  history from the charts endpoint (/api/charts/v1/trade, oldest first, at
  most 2000 bars per answer, paged back by time windows).

  The private half (orders, fills, positions, balances) is not part of this
  unit yet: its methods reject or report. }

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
  sgcTrader_Kraken_Parse, sgcTrader_KrakenFutures_Parse;

const
  { unified derivatives client order ids are UUIDv4: an sgcTrader id of at
    most 20 characters is packed into one (sgcTrader_KrakenFutures_Parse) }
  CS_SGCTRADER_KRAKENF_CLIENT_ID_LEN = CS_SGCTRADER_KRAKENF_CLIENT_ID_MAX;
  CS_SGCTRADER_KRAKENF_BOOK_DEPTH = 100;
  CS_SGCTRADER_KRAKENF_BUCKET_REST = 'rest';
  CS_SGCTRADER_KRAKENF_REST_PER_WINDOW = 20;
  CS_SGCTRADER_KRAKENF_REST_WINDOW_MS = 10000;
  CS_SGCTRADER_KRAKENF_RECONNECT_FIRST_S = 5;
  CS_SGCTRADER_KRAKENF_RECONNECT_MAX_S = 60;
  CS_SGCTRADER_KRAKENF_PING_S = 20;
  CS_SGCTRADER_KRAKENF_FUNDING_POLL_MS = 60000;
  CS_SGCTRADER_KRAKENF_MAX_CANDLE_PAGES = 10;
  CS_SGCTRADER_KRAKENF_CH_PUBLIC = 'pub';
  CS_SGCTRADER_KRAKENF_CH_PUBLIC_CONN = 'pubconn';
  CS_SGCTRADER_KRAKENF_CONN_UP = 'up';
  CS_SGCTRADER_KRAKENF_CONN_DOWN = 'down';
  CS_SGCTRADER_KRAKENF_CONN_ERROR = 'error ';
  CS_SGCTRADER_KRAKENF_CONN_CLOSED = 'closed ';
  CS_SGCTRADER_KRAKENF_CH_PRIVATE = 'priv';
  CS_SGCTRADER_KRAKENF_CH_PRIVATE_CONN = 'privconn';
  { Spot REST: the token of the unified private socket }
  CS_SGCTRADER_KRAKENF_PATH_TOKEN = '/0/private/GetWebSocketsToken';
  { executions, positions, margin and balances }
  CS_SGCTRADER_KRAKENF_PRIVATE_CHANNELS = 4;
  CS_SGCTRADER_KRAKENF_NO_HISTORY = 'Candles: no more history';
  CS_SGCTRADER_KRAKENF_PATH_INSTRUMENTS = '/derivatives/api/v3/instruments';
  CS_SGCTRADER_KRAKENF_PATH_TICKERS = '/derivatives/api/v3/tickers';
  CS_SGCTRADER_KRAKENF_PATH_CANDLES = '/api/charts/v1/trade/';

type
  TsgcTraderBroker_KrakenFutures = class(TsgcTraderBroker)
  private type
    TStreamEntry = record
      Symbol: string;
      WsSymbol: string;
      Stream: TsgcTraderStream;
      Interval: TsgcTraderInterval;
      Sent: Boolean;
    end;

    { one socket and its component; its events reach the engine only while
      its generation is the current one }
    TSink = class
    private
      FBroker: TsgcTraderBroker_KrakenFutures;
      FWS: TsgcWS_API_Kraken_V2;
      FClient: TsgcWebSocketClient;
      FGeneration: Integer;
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
    FUp: Boolean;
    FStreams: TDictionary<string, TStreamEntry>;
    { venue symbol (PF_XBTUSD) to its market; AltName is the unified symbol }
    FMarkets: TDictionary<string, TsgcTraderKrakenMarket>;
    FLastTradeIds: TDictionary<string, Int64>;
    FBook: TsgcTraderKrakenBookUpdate;
    FFundingMs: Int64;
    FFundingBusy: Boolean;
    { private half }
    FPriv: TSink;
    FPrivGen: Integer;
    FCredLock: TCriticalSection;
    FApiKey: string;
    FApiSecret: string;
    FPrivUp: Boolean;
    FPrivReady: Boolean;
    FPrivConn: Integer;
    FPendingAcks: Integer;
    FToken: string;
    FTokenMs: Int64;
    FTokenBusy: Boolean;
    FExecSeq: Int64;
    { req_id of a trading request to its kind and client order ids }
    FReqs: TDictionary<Integer, string>;
    { exchange order id and exec id of every fill applied }
    FFillIds: TDictionary<string, Boolean>;
    { the snapshots of this connection: executions, positions, balances }
    FSnapExec: Boolean;
    FSnapPos: Boolean;
    FSnapBal: Boolean;
    { True while CompleteReconcile runs: a query reads the snapshot }
    FSnapFresh: Boolean;
    { client order id to the order of the last executions snapshot, and the
      ones it listed as open (snap_orders) }
    FSnap: TDictionary<string, TsgcTraderOrder>;
    FSnapOpen: TDictionary<string, Boolean>;
    { unified symbol to the position, asset to the balance (not USD) }
    FPositions: TDictionary<string, TsgcTraderPosition>;
    FBalances: TDictionary<string, TsgcTraderBalance>;
    FMargin: TsgcTraderBalance;
    FHasMargin: Boolean;
    { client order ids waiting for a fresh executions snapshot (True: the
      query follows an unknown order cancel) }
    FQueries: TDictionary<string, Boolean>;
    FRefresh: Boolean;
    function DoWeight: TsgcTraderRateCost;
    function DoFetch(aClient: TObject; const aKey: string;
      const aCall: TFunc<TsgcHTTP_API_Kraken_Futures_Rest, string>): string;
    function DoErrorText(E: Exception): string;
    function DoRestError(const aWhat, aSymbol: string): TsgcTraderRestError;
    function DoStreamKey(aStream: TsgcTraderStream; const aWsSymbol: string;
      aInterval: TsgcTraderInterval): string;
    function DoCreateSink(aPrivate: Boolean): TSink;
    procedure DoRetire;
    procedure DoRetirePrivate;
    function DoCanWrite: Boolean;
    procedure DoSendStream(const aEntry: TStreamEntry; aSubscribe: Boolean);
    procedure DoSendAll;
    procedure DoMarkUnsent;
    procedure DoApplyPairs(const aPairs: TsgcTraderKrakenPairs);
    procedure DoApplyFundings(const aFundings: TArray<TsgcTraderFunding>);
    procedure DoRequestFunding;
    procedure DoHandleTrades(const aRaw: string;
      const aMarket: TsgcTraderKrakenMarket);
    procedure DoHandlePublic(const aRaw: string);
    procedure DoHandleConn(const aRaw: string);
    function DoFetchToken(aClient: TObject): string;
    procedure DoRequestToken(aSubscribe: Boolean);
    procedure DoWritePrivate(const aMethod, aChannel: string);
    procedure DoSubscribePrivate;
    procedure DoCheckReady;
    function DoCanTrade: Boolean;
    function DoTradingWS: TsgcWS_API_Kraken_V2;
    procedure DoTrack(const aKind: string; const aIds: array of string);
    function DoMapSymbol(const aVenueSymbol: string;
      out aSymbol: string): Boolean;
    function DoVenueId(const aClientOrderId: string): string;
    function DoClientIdFromVenue(const aClOrdId: string): string;
    function DoClientIdOf(const aExec: TsgcTraderKrakenExec): string;
    procedure DoHandlePrivateConn(const aRaw: string);
    procedure DoHandlePrivate(const aRaw: string);
    procedure DoHandleAnswer(const aAnswer: TsgcTraderKrakenAnswer);
    procedure DoHandleExecutions(const aRaw: string);
    procedure DoHandlePositions(const aRaw: string);
    procedure DoHandleMargin(const aRaw: string);
    procedure DoHandleBalances(const aRaw: string);
    procedure DoApplyFillOnce(const aFill: TsgcTraderFill);
    procedure DoQuery(const aClientOrderId: string; aAfterCancel: Boolean);
    procedure DoResolveQuery(const aClientOrderId: string;
      aAfterCancel: Boolean);
    procedure DoResolveQueries;
    procedure DoFailQueries(const aReason: string);
    procedure DoCancelUnknown(const aClientOrderId, aReason: string);
    procedure DoCancelNotFound(const aClientOrderId: string);
  protected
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
    procedure DoSendAmend(const aOrder: TsgcTraderOrder;
      const aNewPrice, aNewQty: TsgcTraderDecimal); override;
    function DoSendCancelAll(const aSymbol: string;
      const aOrders: TArray<TsgcTraderOrder>): Boolean; override;
    procedure DoQueryOrder(const aOrder: TsgcTraderOrder); override;
    procedure DoResyncBook(const aSymbol: string); override;
    function DoDropPublic: Boolean; override;
    function DoPublicKeepAliveMs: Int64; override;
    function DoSequencePolicy(const aSymbol: string)
      : TsgcTraderBookSeqPolicy; override;
    procedure DoTick; override;
  public
    constructor Create(const aBrokerId, aProfile: string;
      const aTimeSource: TsgcTraderTimeSource = nil);
    destructor Destroy; override;
    { a Kraken API key with the Access WebSocket API permission (the token
      of the unified private socket), not a Derivatives key }
    procedure SetCredentials(const aApiKey, aApiSecret: string);
    function SupportedOrderKinds: TsgcTraderOrderKinds; override;
  end;

implementation

uses
  // sgc
  sgcWebSocket_Client_Base, sgcTrader_Log, sgcTrader_Orders;

const
  { longest wait of the destructor for a start or stop thread of a client }
  CS_SGCTRADER_KRAKENF_QUIESCE_MS = 30000;

type
  TsgcTraderKrakenFuturesWS = class(TsgcWS_API_Kraken_V2)
  private
    FToken: string;
    FLastReqId: Integer;
  protected
    { the token of the adapter (REST GetWebSocketsToken on a REST worker)
      instead of the one the component mints on the calling thread; the
      order methods of the unified socket name the asset class }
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
  TsgcTraderKrakenFuturesClient = class(TsgcTraderWSClient)
  end;

  TsgcTraderKrakenFuturesLevels = array [0 .. $FFFFFF] of TsgcTraderBookLevel;
  PsgcTraderKrakenFuturesLevels = ^TsgcTraderKrakenFuturesLevels;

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

procedure TsgcTraderKrakenFuturesWS.DoTradingMethod(const aMethod,
  aParams: String);
var
  vParams: string;
begin
  vParams := '"asset_class": "derivatives"';
  if aParams <> '' then
    vParams := vParams + ', ' + aParams;
  vParams := vParams + ', "token": "' + FToken + '"';
  FLastReqId := GetNextReqId;
  DoWriteData(DoGetFrame(aMethod, vParams, FLastReqId));
end;

function TsgcTraderKrakenFuturesWS.NextReqId: Integer;
begin
  Result := GetNextReqId;
end;

procedure DoSetupSocket(aClient: TsgcWebSocketClient; aWS: TsgcWS_API_Kraken_V2;
  const aApiKey: string);
begin
  aClient.NotifyEvents := neNoSync;
  aClient.TLSOptions.IOHandler := iohSChannel;
  sgcTraderSetConnectTimeouts(aClient);
  aClient.WatchDog.Interval := CS_SGCTRADER_KRAKENF_RECONNECT_FIRST_S;
  aClient.WatchDog.MaxInterval := CS_SGCTRADER_KRAKENF_RECONNECT_MAX_S;
  aClient.WatchDog.Backoff := wdbExponential;
  aClient.WatchDog.BackoffMultiplier := 2;
  aClient.WatchDog.Jitter := 0;
  aClient.WatchDog.Attempts := 0;
  aClient.WatchDog.Enabled := True;
  // ... the component answers the heartbeat with the application ping
  aClient.HeartBeat.Interval := CS_SGCTRADER_KRAKENF_PING_S;
  aClient.HeartBeat.Enabled := True;
  TsgcTraderKrakenFuturesWS(aWS).NotifyEvents := neNoSync;
  aWS.RawMessages := True;
  aWS.Kraken.Resubscribe := False;
  // ... no ApiKey: the public host wss://uws.kraken.com/v2/public, with one
  // ... the private host wss://uws.kraken.com/v2/private
  aWS.Kraken.Endpoint := kepUnified;
  aWS.Kraken.AssetClass := kacDerivatives;
  aWS.Kraken.Beta := False;
  aWS.Kraken.ApiKey := aApiKey;
  aWS.Client := aClient;
end;

{ TsgcTraderBroker_KrakenFutures.TSink }

destructor TsgcTraderBroker_KrakenFutures.TSink.Destroy;
begin
  if FClient <> nil then
  begin
    FClient.WatchDog.Enabled := False;
    // ... a start or stop thread may still be queued or connecting
    TsgcTraderWSClient(FClient).WaitIdle(CS_SGCTRADER_KRAKENF_QUIESCE_MS);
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

function TsgcTraderBroker_KrakenFutures.TSink.DoCurrent: Boolean;
begin
  // ... an aligned Integer read is atomic
  if FPrivate then
    Result := FGeneration = FBroker.FPrivGen
  else
    Result := FGeneration = FBroker.FGen;
end;

function TsgcTraderBroker_KrakenFutures.TSink.DoChannel(aConn: Boolean): string;
begin
  if FPrivate and aConn then
    Result := CS_SGCTRADER_KRAKENF_CH_PRIVATE_CONN
  else if FPrivate then
    Result := CS_SGCTRADER_KRAKENF_CH_PRIVATE
  else if aConn then
    Result := CS_SGCTRADER_KRAKENF_CH_PUBLIC_CONN
  else
    Result := CS_SGCTRADER_KRAKENF_CH_PUBLIC;
end;

procedure TsgcTraderBroker_KrakenFutures.TSink.DoPush(const aChannel,
  aRaw: string);
begin
  if DoCurrent then
    // ... a private item is recorded with the private mark
    FBroker.PushInbound(aChannel, FBroker.Clock.LocalNow, aRaw, FPrivate);
end;

procedure TsgcTraderBroker_KrakenFutures.TSink.DoStart;
begin
  TsgcTraderWSClient(FClient).Request(True);
end;

procedure TsgcTraderBroker_KrakenFutures.TSink.DoStop;
begin
  TsgcTraderWSClient(FClient).Request(False);
end;

function TsgcTraderBroker_KrakenFutures.TSink.DoStopped: Boolean;
begin
  // ... Active reads the connection pointer of the client, it does not
  // ... touch the socket
  Result := (FClient = nil) or (TsgcTraderWSClient(FClient).Idle and
    not FClient.Active);
end;

procedure TsgcTraderBroker_KrakenFutures.TSink.OnConnect
  (Connection: TsgcWSConnection);
begin
  if DoCurrent then
    DoPush(DoChannel(True), CS_SGCTRADER_KRAKENF_CONN_UP)
  else
    // ... a start that ran after the stop of a retired client: close it
    DoStop;
end;

procedure TsgcTraderBroker_KrakenFutures.TSink.OnDisconnect
  (Connection: TsgcWSConnection; Code: Integer);
begin
  DoPush(DoChannel(True), CS_SGCTRADER_KRAKENF_CONN_DOWN);
end;

procedure TsgcTraderBroker_KrakenFutures.TSink.OnMessage
  (Connection: TsgcWSConnection; const Text: string);
begin
  DoPush(DoChannel(False), Text);
end;

procedure TsgcTraderBroker_KrakenFutures.TSink.OnError
  (Connection: TsgcWSConnection; const Error: string);
begin
  DoPush(DoChannel(True), CS_SGCTRADER_KRAKENF_CONN_ERROR + Error);
end;

procedure TsgcTraderBroker_KrakenFutures.TSink.OnException
  (Connection: TsgcWSConnection; E: Exception);
begin
  // ... a failed connect arrives here; a graceful close is a disconnect
  DoPush(DoChannel(True), sgcTraderSocketExceptionItem(E,
    CS_SGCTRADER_KRAKENF_CONN_ERROR, CS_SGCTRADER_KRAKENF_CONN_CLOSED));
end;

procedure TsgcTraderBroker_KrakenFutures.TSink.OnBeforeWatchDog(Sender: TObject;
  var Handled: Boolean);
begin
  // ... the WatchDog keeps its timer and attempts; its start goes through
  // ... DoStart so the destructor knows about the thread
  Handled := True;
  if DoCurrent and not FClient.Active then
    DoStart;
end;

{ TsgcTraderBroker_KrakenFutures }

constructor TsgcTraderBroker_KrakenFutures.Create(const aBrokerId,
  aProfile: string; const aTimeSource: TsgcTraderTimeSource);
begin
  inherited Create(aBrokerId, aProfile, aTimeSource);
  // ... no bcLeverage or bcMarginMode: REST /leveragepreferences needs a
  // ... Derivatives key, the unified socket has no verified equivalent; no
  // ... bcTestnet: the unified socket has no demo host
  SetCapabilities([bcLinearPerp, bcAmend, bcWSOrderEntry],
    CS_SGCTRADER_KRAKENF_CLIENT_ID_LEN);
  RateLimiter.AddBucket(CS_SGCTRADER_KRAKENF_BUCKET_REST,
    CS_SGCTRADER_KRAKENF_REST_PER_WINDOW, CS_SGCTRADER_KRAKENF_REST_WINDOW_MS);
  FStreams := TDictionary<string, TStreamEntry>.Create;
  FMarkets := TDictionary<string, TsgcTraderKrakenMarket>.Create;
  FLastTradeIds := TDictionary<string, Int64>.Create;
  FRetired := TsgcTraderRetiredSinks.Create;
  FBook.Init(2 * CS_SGCTRADER_KRAKENF_BOOK_DEPTH);
  FCredLock := TCriticalSection.Create;
  FReqs := TDictionary<Integer, string>.Create;
  FFillIds := TDictionary<string, Boolean>.Create;
  FSnap := TDictionary<string, TsgcTraderOrder>.Create;
  FSnapOpen := TDictionary<string, Boolean>.Create;
  FPositions := TDictionary<string, TsgcTraderPosition>.Create;
  FBalances := TDictionary<string, TsgcTraderBalance>.Create;
  FQueries := TDictionary<string, Boolean>.Create;
end;

destructor TsgcTraderBroker_KrakenFutures.Destroy;
begin
  inherited;
  // ... Stop (inherited) retires the sink on the engine worker; a broker that
  // ... was never started may still hold one
  DoRetire;
  DoRetirePrivate;
  FRetired.Free;
  FQueries.Free;
  FBalances.Free;
  FPositions.Free;
  FSnapOpen.Free;
  FSnap.Free;
  FFillIds.Free;
  FReqs.Free;
  FCredLock.Free;
  FLastTradeIds.Free;
  FMarkets.Free;
  FStreams.Free;
end;

function TsgcTraderBroker_KrakenFutures.DoWeight: TsgcTraderRateCost;
begin
  Result := TsgcTraderRateCost.Create(CS_SGCTRADER_KRAKENF_BUCKET_REST, 1);
end;

function TsgcTraderBroker_KrakenFutures.DoFetch(aClient: TObject;
  const aKey: string; const aCall: TFunc<TsgcHTTP_API_Kraken_Futures_Rest,
  string>): string;
var
  vCall: TFunc<TsgcHTTP_API_Kraken_Futures_Rest, string>;
begin
  vCall := aCall;
  Result := FetchRest(aClient, aKey, function(aRestClient: TObject): string
    begin
      try
        Result := vCall(TsgcHTTP_API_Kraken_Futures_Rest(aRestClient));
      except
        on E: EsgcHTTPAPIProtocolException do
          raise EsgcTraderBrokerHttp.Create(E.ErrorCode, E.RetryAfterMs,
            E.ErrorMessage);
      end;
    end);
end;

function TsgcTraderBroker_KrakenFutures.DoErrorText(E: Exception): string;
begin
  if E is EsgcTraderBrokerHttp then
    Result := 'HTTP ' + IntToStr(EsgcTraderBrokerHttp(E).Status) + ' ' +
      Copy(EsgcTraderBrokerHttp(E).Body, 1, 200)
  else
    Result := E.Message;
end;

function TsgcTraderBroker_KrakenFutures.DoRestError(const aWhat,
  aSymbol: string): TsgcTraderRestError;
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

function TsgcTraderBroker_KrakenFutures.DoStreamKey(aStream: TsgcTraderStream;
const aWsSymbol: string; aInterval: TsgcTraderInterval): string;
begin
  Result := IntToStr(Ord(aStream)) + '|' + aWsSymbol;
  if aStream = stCandles then
    Result := Result + '|' +
      IntToStr(sgcTraderKrakenIntervalMinutes(aInterval));
end;

function TsgcTraderBroker_KrakenFutures.DoCreateSink(aPrivate: Boolean): TSink;
var
  vClient: TsgcTraderKrakenFuturesClient;
  vWS: TsgcTraderKrakenFuturesWS;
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
    vClient := TsgcTraderKrakenFuturesClient.Create(nil);
    Result.FClient := vClient;
    vWS := TsgcTraderKrakenFuturesWS.Create(nil);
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

procedure TsgcTraderBroker_KrakenFutures.DoRetire;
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

procedure TsgcTraderBroker_KrakenFutures.DoRetirePrivate;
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

function TsgcTraderBroker_KrakenFutures.DoCanWrite: Boolean;
begin
  Result := FUp and (FSink <> nil);
end;

procedure TsgcTraderBroker_KrakenFutures.DoSendStream
  (const aEntry: TStreamEntry; aSubscribe: Boolean);
var
  vWS: TsgcWS_API_Kraken_V2;
begin
  vWS := FSink.FWS;
  case aEntry.Stream of
    stBook:
      if aSubscribe then
        vWS.SubscribeBook([aEntry.WsSymbol], kde100)
      else
        vWS.UnSubscribeBook([aEntry.WsSymbol], kde100);
    stTrades:
      if aSubscribe then
        vWS.SubscribeTrade([aEntry.WsSymbol])
      else
        vWS.UnSubscribeTrade([aEntry.WsSymbol]);
    stTicker:
      if aSubscribe then
        vWS.SubscribeTicker([aEntry.WsSymbol])
      else
        vWS.UnSubscribeTicker([aEntry.WsSymbol]);
    stCandles:
      if aSubscribe then
        vWS.SubscribeOHLC([aEntry.WsSymbol], DoWSInterval(aEntry.Interval))
      else
        vWS.UnSubscribeOHLC([aEntry.WsSymbol], DoWSInterval(aEntry.Interval));
  end;
end;

procedure TsgcTraderBroker_KrakenFutures.DoSendAll;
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

procedure TsgcTraderBroker_KrakenFutures.DoMarkUnsent;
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

procedure TsgcTraderBroker_KrakenFutures.DoConnectPublic;
begin
  if FSink = nil then
    FSink := DoCreateSink(False);
  // ... returns at once: every outcome comes back as a conn item
  FSink.DoStart;
end;

procedure TsgcTraderBroker_KrakenFutures.DoConnectPrivate;
begin
  // ... a replay pushes the private conn items itself
  if Offline then
    Exit;
  if FPriv = nil then
    FPriv := DoCreateSink(True);
  // ... returns at once: every outcome comes back as a conn item
  FPriv.DoStart;
end;

procedure TsgcTraderBroker_KrakenFutures.DoDisconnect;
begin
  DoRetire;
  DoRetirePrivate;
  FPrivUp := False;
  FPrivReady := False;
  FPendingAcks := 0;
  FToken := '';
  FTokenMs := 0;
  FRefresh := False;
  FReqs.Clear;
  FQueries.Clear;
  FUp := False;
  // ... a new connection holds nothing: every stream is sent again
  DoMarkUnsent;
end;

procedure TsgcTraderBroker_KrakenFutures.DoSubscribe(const aSymbol: string;
aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vInstrument: TsgcTraderInstrument;
  vStream: TsgcTraderStream;
  vEntry: TStreamEntry;
  vKey: string;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) or
    not FMarkets.ContainsKey(vInstrument.NativeSymbol) then
    raise EsgcTraderBroker.Create('unknown instrument ' + aSymbol);
  if (stCandles in aStreams) and (sgcTraderKrakenFuturesResolution(aInterval)
    = '') then
    raise EsgcTraderBroker.Create
      ('Kraken Futures has no candles of this interval');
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
    // ... a book subscribe brings its own snapshot
    if DoCanWrite then
    begin
      DoSendStream(vEntry, True);
      vEntry.Sent := True;
    end;
    FStreams.Add(vKey, vEntry);
  end;
end;

procedure TsgcTraderBroker_KrakenFutures.DoUnsubscribe(const aSymbol: string;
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
    vKey := DoStreamKey(vStream, vInstrument.NativeSymbol, aInterval);
    if not FStreams.TryGetValue(vKey, vEntry) then
      Continue;
    FStreams.Remove(vKey);
    if vStream = stTrades then
      FLastTradeIds.Remove(vInstrument.NativeSymbol);
    if vEntry.Sent and DoCanWrite then
      DoSendStream(vEntry, False);
  end;
end;

procedure TsgcTraderBroker_KrakenFutures.DoResyncBook(const aSymbol: string);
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
  DoSendStream(vEntry, False);
  DoSendStream(vEntry, True);
end;

function TsgcTraderBroker_KrakenFutures.DoSequencePolicy(const aSymbol: string)
  : TsgcTraderBookSeqPolicy;
begin
  Result := bspKrakenV2;
end;

procedure TsgcTraderBroker_KrakenFutures.DoHandleTrades(const aRaw: string;
const aMarket: TsgcTraderKrakenMarket);
var
  vTrades: TArray<TsgcTraderTrade>;
  vLast, vId: Int64;
  i: Integer;
begin
  if not sgcTraderKrakenParseTrades(aRaw, aMarket, vTrades) then
  begin
    ReportMessage(bekError, aMarket.AltName, 'Kraken Futures: malformed trade '
      + Copy(aRaw, 1, 200));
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
    vTrades[i].Symbol := aMarket.AltName;
    ApplyTrade(vTrades[i]);
  end;
  FLastTradeIds.AddOrSetValue(aMarket.Symbol, vLast);
  if Length(vTrades) > 0 then
    NotifyPublicMessage(vTrades[High(vTrades)].Time);
end;

procedure TsgcTraderBroker_KrakenFutures.DoHandlePublic(const aRaw: string);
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
    ReportMessage(bekError, '', 'Kraken Futures: malformed message ' +
      Copy(aRaw, 1, 200));
    Exit;
  end;
  if vRoute.Method <> '' then
  begin
    // ... acks of subscribe and unsubscribe; pong carries no success
    if (vRoute.Method <> 'pong') and not vRoute.Success then
      ReportMessage(bekError, vRoute.Symbol, 'Kraken Futures refused ' +
        vRoute.Method + ': ' + vRoute.Error);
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
              ApplyBookDelta(vMarket.AltName,
                Slice(PsgcTraderKrakenFuturesLevels(FBook.Bids)^,
                FBook.BidCount), Slice(PsgcTraderKrakenFuturesLevels(FBook.Asks)
                ^, FBook.AskCount), FBook.SeqInfo(vMarket,
                CS_SGCTRADER_KRAKENF_BOOK_DEPTH));
            end
            else
              ReportMessage(bekError, vMarket.AltName,
                'Kraken Futures: malformed book ' + Copy(aRaw, 1, 200));
          kchTrade:
            DoHandleTrades(aRaw, vMarket);
          kchTicker:
            begin
              if not TryGetTicker(vMarket.AltName, vTicker) then
                vTicker := Default (TsgcTraderTicker);
              vTicker.Symbol := vMarket.Symbol;
              if sgcTraderKrakenParseTicker(aRaw, vMarket, vTicker) then
              begin
                vTicker.Symbol := vMarket.AltName;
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
                ApplyCandle(vMarket.AltName, vInterval, vCandles[i]);
            end;
        end;
      end;
  end;
end;

procedure TsgcTraderBroker_KrakenFutures.DoHandleConn(const aRaw: string);
begin
  if aRaw = CS_SGCTRADER_KRAKENF_CONN_UP then
  begin
    if not FUp then
    begin
      FUp := True;
      NotifyPublicConnected;
      DoSendAll;
    end;
  end
  else if aRaw = CS_SGCTRADER_KRAKENF_CONN_DOWN then
  begin
    // ... a new connection holds nothing: its streams are sent again
    DoMarkUnsent;
    if FUp then
    begin
      FUp := False;
      NotifyPublicDisconnected;
    end;
  end
  else if StartsStr(CS_SGCTRADER_KRAKENF_CONN_CLOSED, aRaw) then
    sgcTraderLog.Info('KrakenFutures', 'the venue closed the connection, ' +
      Copy(aRaw, Length(CS_SGCTRADER_KRAKENF_CONN_CLOSED) + 1, MaxInt))
  else if StartsStr(CS_SGCTRADER_KRAKENF_CONN_ERROR, aRaw) then
    ReportMessage(bekError, '', 'Kraken Futures: ' + Copy(aRaw,
      Length(CS_SGCTRADER_KRAKENF_CONN_ERROR) + 1, MaxInt));
end;

procedure TsgcTraderBroker_KrakenFutures.DoHandleMessage(const aChannel,
  aRaw: string; aRecvMs: Int64);
begin
  if aChannel = CS_SGCTRADER_KRAKENF_CH_PUBLIC then
    DoHandlePublic(aRaw)
  else if aChannel = CS_SGCTRADER_KRAKENF_CH_PUBLIC_CONN then
    DoHandleConn(aRaw)
  else if aChannel = CS_SGCTRADER_KRAKENF_CH_PRIVATE then
    DoHandlePrivate(aRaw)
  else if aChannel = CS_SGCTRADER_KRAKENF_CH_PRIVATE_CONN then
    DoHandlePrivateConn(aRaw);
end;

function TsgcTraderBroker_KrakenFutures.DoCreateRestClient: TObject;
var
  vClient: TsgcHTTP_API_Kraken_Futures_Rest;
begin
  vClient := TsgcHTTP_API_Kraken_Futures_Rest.Create(nil);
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

procedure TsgcTraderBroker_KrakenFutures.DoApplyPairs
  (const aPairs: TsgcTraderKrakenPairs);
var
  vList: TArray<TsgcTraderInstrument>;
  vMarket: TsgcTraderKrakenMarket;
  i: Integer;
begin
  FMarkets.Clear;
  vList := nil;
  for i := 0 to High(aPairs.Pairs) do
    if vMarket.Init(aPairs.Pairs[i].Instrument.NativeSymbol,
      aPairs.Pairs[i].AltName, aPairs.Pairs[i].Instrument.PriceTick,
      aPairs.Pairs[i].Instrument.LotStep, aPairs.Pairs[i].PricePrecision,
      aPairs.Pairs[i].QtyPrecision) then
    begin
      FMarkets.AddOrSetValue(vMarket.Symbol, vMarket);
      vList := vList + [aPairs.Pairs[i].Instrument];
    end;
  if aPairs.Skipped > 0 then
    sgcTraderLog.Info('KrakenFutures', IntToStr(aPairs.Skipped) +
      ' instruments skipped (not a PF_ linear perpetual)');
  ApplyInstruments(vList);
end;

procedure TsgcTraderBroker_KrakenFutures.DoApplyFundings(const aFundings
  : TArray<TsgcTraderFunding>);
var
  vMarket: TsgcTraderKrakenMarket;
  vFunding: TsgcTraderFunding;
  i: Integer;
begin
  for i := 0 to High(aFundings) do
    if FMarkets.TryGetValue(aFundings[i].Symbol, vMarket) then
    begin
      vFunding := aFundings[i];
      vFunding.Symbol := vMarket.AltName;
      ApplyFunding(vFunding);
    end;
end;

procedure TsgcTraderBroker_KrakenFutures.DoRequestFunding;
begin
  if FFundingBusy then
    Exit;
  FFundingBusy := True;
  FFundingMs := Clock.LocalNow;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vServer: Int64;
      vFundings: TArray<TsgcTraderFunding>;
    begin
      try
        vFundings := sgcTraderKrakenFuturesParseTickers(DoFetch(aClient,
          'GET ' + CS_SGCTRADER_KRAKENF_PATH_TICKERS,
          function(aRest: TsgcHTTP_API_Kraken_Futures_Rest): string
          begin
            Result := aRest.GetTickers;
          end), vServer);
      finally
        PostCommand(procedure
          begin
            FFundingBusy := False;
          end);
      end;
      PostCommand(procedure
        begin
          DoApplyFundings(vFundings);
        end);
    end, DoRestError('Funding', '')));
end;

procedure TsgcTraderBroker_KrakenFutures.DoLoadInstruments;
begin
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight, DoWeight],
    procedure(aClient: TObject)
    var
      vSend, vRecv, vServer: Int64;
      vPairs: TsgcTraderKrakenPairs;
      vFundings: TArray<TsgcTraderFunding>;
    begin
      vSend := Clock.LocalNow;
      vPairs := sgcTraderKrakenFuturesParseInstruments(DoFetch(aClient,
        'GET ' + CS_SGCTRADER_KRAKENF_PATH_INSTRUMENTS,
        function(aRest: TsgcHTTP_API_Kraken_Futures_Rest): string
        begin
          Result := aRest.GetInstruments;
        end), BrokerId, vServer);
      vRecv := Clock.LocalNow;
      if vServer > 0 then
        NotifyServerTime(vSend, vServer, vRecv);
      vFundings := sgcTraderKrakenFuturesParseTickers(DoFetch(aClient,
        'GET ' + CS_SGCTRADER_KRAKENF_PATH_TICKERS,
        function(aRest: TsgcHTTP_API_Kraken_Futures_Rest): string
        begin
          Result := aRest.GetTickers;
        end), vServer);
      PostCommand(procedure
        begin
          DoApplyPairs(vPairs);
          DoApplyFundings(vFundings);
          FFundingMs := Clock.LocalNow;
        end);
    end, DoRestError('Load instruments', '')));
end;

procedure TsgcTraderBroker_KrakenFutures.DoRequestCandles(const aSymbol: string;
aInterval: TsgcTraderInterval; aEndTime: Int64; aCount: Integer);
var
  vInstrument: TsgcTraderInstrument;
  vSymbol, vNative, vResolution: string;
  vStepS, vNowS: Int64;
  vCount: Integer;
begin
  if aCount <= 0 then
    Exit;
  vResolution := sgcTraderKrakenFuturesResolution(aInterval);
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) or
    not FMarkets.ContainsKey(vInstrument.NativeSymbol) or (vResolution = '')
  then
  begin
    ReportMessage(bekError, aSymbol, 'Candles: unknown instrument or interval');
    Exit;
  end;
  vSymbol := aSymbol;
  vNative := vInstrument.NativeSymbol;
  vCount := aCount;
  vStepS := Int64(sgcTraderKrakenIntervalMinutes(aInterval)) * 60;
  vNowS := Clock.ServerNow div 1000;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vAll, vPage, vCandles: TArray<TsgcTraderCandle>;
      vFrom, vTo, vOldest: Int64;
      vMore: Boolean;
      vPages, vWant, i: Integer;
      vPath: string;
    begin
      // ... a window [to - n * interval, to] per answer, then the window
      // ... before the oldest bar: the answer is oldest first
      if aEndTime > 0 then
        vTo := aEndTime div 1000
      else
        vTo := vNowS;
      vAll := nil;
      vPages := 0;
      repeat
        vWant := vCount - Length(vAll);
        if vWant > CS_SGCTRADER_KRAKENF_CANDLES_MAX then
          vWant := CS_SGCTRADER_KRAKENF_CANDLES_MAX;
        vFrom := vTo - Int64(vWant) * vStepS;
        vPath := CS_SGCTRADER_KRAKENF_PATH_CANDLES + vNative + '/' + vResolution
          + '?from=' + IntToStr(vFrom) + '&to=' + IntToStr(vTo);
        vPage := sgcTraderKrakenFuturesParseCandles(DoFetch(aClient,
          'GET ' + vPath,
          function(aRest: TsgcHTTP_API_Kraken_Futures_Rest): string
          begin
            Result := aRest.GetCandles('trade', vNative, vResolution,
              vFrom, vTo);
          end), vMore);
        Inc(vPages);
        vCandles := nil;
        if Length(vAll) > 0 then
          vOldest := vAll[0].OpenTime
        else
          vOldest := High(Int64);
        for i := 0 to High(vPage) do
          if ((aEndTime <= 0) or (vPage[i].OpenTime <= aEndTime)) and
            (vPage[i].OpenTime < vOldest) then
            vCandles := vCandles + [vPage[i]];
        vAll := vCandles + vAll;
        vTo := vFrom - vStepS;
      until (Length(vPage) = 0) or (Length(vAll) >= vCount) or
        (vPages >= CS_SGCTRADER_KRAKENF_MAX_CANDLE_PAGES);
      if Length(vAll) > vCount then
        vAll := Copy(vAll, Length(vAll) - vCount, vCount);
      if Length(vAll) = 0 then
      begin
        ReportMessage(bekInfo, vSymbol, CS_SGCTRADER_KRAKENF_NO_HISTORY);
        Exit;
      end;
      // ... the last bar of a window that reaches now is still open
      if vAll[High(vAll)].OpenTime + vStepS * 1000 > vNowS * 1000 then
        vAll[High(vAll)].Closed := False;
      PostCommand(procedure
        begin
          ApplyCandleHistory(vSymbol, aInterval, vAll);
        end);
    end, DoRestError('Candles', aSymbol)));
end;

procedure TsgcTraderBroker_KrakenFutures.DoTick;
begin
  inherited;
  // ... a stopped sink is freed once its stop has completed
  FRetired.Sweep(Clock.LocalNow);
  // ... the unified ticker carries no funding: poll the public /tickers
  if not Offline and FUp and (FMarkets.Count > 0) and
    (Clock.LocalNow - FFundingMs >= CS_SGCTRADER_KRAKENF_FUNDING_POLL_MS) then
    DoRequestFunding;
  // ... a token is accepted within 15 minutes of its creation: a new one
  // ... before that
  if FPrivReady and (FToken <> '') and not FTokenBusy and
    sgcTraderKrakenTokenDue(FTokenMs, Clock.LocalNow) then
    DoRequestToken(False);
end;

{ --- private half: the unified private socket ---
  Transport. wss://uws.kraken.com/v2/private with a token of the Spot REST
  GetWebSocketsToken (a Kraken API key with the Access WebSocket API
  permission, not a Derivatives key): executions, positions (with_margin),
  margin and balances, order entry with add_order, amend_order,
  cancel_order and cancel_all, asset_class derivatives. The Futures WS v1
  (retired 2027-03-01) and the Derivatives REST keys are not used.
  Reconcile. The REST v3 account endpoints need a Derivatives key, so the
  reconcile reads the snapshots every private subscription sends: the open
  orders and the last trades (executions snap_orders and snap_trades), the
  positions and the balances. Trading is allowed once the token, the four
  acks and the three snapshots of the connection are in. A query by client
  order id (an order left unknown by the reconcile, a timeout, the cancel
  of an unknown order) reads the executions snapshot of the reconcile, or
  asks for a fresh one (unsubscribe and subscribe executions); nothing is
  ever resent. }

procedure TsgcTraderBroker_KrakenFutures.SetCredentials(const aApiKey,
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

function TsgcTraderBroker_KrakenFutures.SupportedOrderKinds
  : TsgcTraderOrderKinds;
begin
  // ... limit (gtc, ioc), post only limit and market (the venue fills a
  // ... market order IOC within its price protection)
  Result := [tokMarket, tokLimit, tokLimitMaker];
end;

function TsgcTraderBroker_KrakenFutures.DoFetchToken(aClient: TObject): string;
var
  vError: string;
begin
  Result := FetchRest(aClient, 'POST ' + CS_SGCTRADER_KRAKENF_PATH_TOKEN,
    function(aRestClient: TObject): string
    var
      vApi: TsgcHTTP_API_Kraken_Rest;
    begin
      // ... the token comes from the Spot REST host: a client of its own
      vApi := TsgcHTTP_API_Kraken_Rest.Create(nil);
      try
        vApi.TLSOptions.IOHandler := iohSChannel;
        sgcTraderSetRestTimeouts(vApi);
        FCredLock.Enter;
        try
          vApi.KrakenOptions.ApiKey := FApiKey;
          vApi.KrakenOptions.ApiSecret := FApiSecret;
        finally
          FCredLock.Leave;
        end;
        try
          Result := vApi.GetWebSocketsToken;
        except
          on E: EsgcHTTPAPIProtocolException do
            raise EsgcTraderBrokerHttp.Create(E.ErrorCode, E.RetryAfterMs,
              E.ErrorMessage);
        end;
      finally
        vApi.Free;
      end;
    end);
  // ... a refusal is HTTP 200 with a non empty error array
  vError := sgcTraderKrakenRestError(Result);
  if vError <> '' then
    raise EsgcTraderKrakenVenue.Create(vError);
end;

procedure TsgcTraderBroker_KrakenFutures.DoRequestToken(aSubscribe: Boolean);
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
      vToken := sgcTraderKrakenParseToken(DoFetchToken(aClient), vExpires);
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
          DoCheckReady;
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
            ReportMessage(bekError, '', 'Kraken Futures GetWebSocketsToken: '
              + vReason);
        end);
    end));
end;

procedure TsgcTraderBroker_KrakenFutures.DoWritePrivate(const aMethod,
  aChannel: string);
begin
  FPriv.FClient.WriteData(sgcTraderKrakenFuturesPrivateSubscribe(aMethod,
    aChannel, FToken, TsgcTraderKrakenFuturesWS(FPriv.FWS).NextReqId));
end;

procedure TsgcTraderBroker_KrakenFutures.DoSubscribePrivate;
begin
  // ... the component keeps no subscriptions (Resubscribe False): every
  // ... connection subscribes again, with its own token
  if Offline or (FPriv = nil) then
    Exit;
  TsgcTraderKrakenFuturesWS(FPriv.FWS).Token := FToken;
  try
    DoWritePrivate('subscribe', 'executions');
    DoWritePrivate('subscribe', 'positions');
    DoWritePrivate('subscribe', 'margin');
    DoWritePrivate('subscribe', 'balances');
  except
    on E: Exception do
      ReportMessage(bekError, '', 'Kraken Futures private subscribe: ' +
        E.Message);
  end;
end;

procedure TsgcTraderBroker_KrakenFutures.DoCheckReady;
begin
  if not FPrivUp or FPrivReady or (FToken = '') or (FPendingAcks > 0) or
    not FSnapExec or not FSnapPos or not FSnapBal then
    Exit;
  // ... the base reconciles from the snapshots before trading
  FPrivReady := True;
  NotifyAuthenticated;
  NotifyPrivateReady;
end;

function TsgcTraderBroker_KrakenFutures.DoCanTrade: Boolean;
begin
  Result := FPrivReady and (FPriv <> nil) and (FToken <> '');
end;

function TsgcTraderBroker_KrakenFutures.DoTradingWS: TsgcWS_API_Kraken_V2;
begin
  Result := FPriv.FWS;
  TsgcTraderKrakenFuturesWS(Result).Token := FToken;
end;

procedure TsgcTraderBroker_KrakenFutures.DoTrack(const aKind: string;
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
  FReqs.AddOrSetValue(TsgcTraderKrakenFuturesWS(FPriv.FWS).LastReqId, vText);
end;

function TsgcTraderBroker_KrakenFutures.DoMapSymbol(const aVenueSymbol: string;
out aSymbol: string): Boolean;
var
  vMarket: TsgcTraderKrakenMarket;
begin
  Result := FMarkets.TryGetValue(aVenueSymbol, vMarket);
  if Result then
    aSymbol := vMarket.AltName;
end;

function TsgcTraderBroker_KrakenFutures.DoVenueId(const aClientOrderId
  : string): string;
begin
  Result := sgcTraderKrakenFuturesClientIdToVenue(aClientOrderId);
  // ... an order placed outside sgcTrader keeps the cl_ord_id it came with
  if Result = '' then
    Result := aClientOrderId;
end;

function TsgcTraderBroker_KrakenFutures.DoClientIdFromVenue(const aClOrdId
  : string): string;
begin
  Result := sgcTraderKrakenFuturesClientIdFromVenue(aClOrdId);
  if not StartsStr(CS_SGCTRADER_ORDERID_PREFIX, Result) then
    Result := aClOrdId;
end;

function TsgcTraderBroker_KrakenFutures.DoClientIdOf
  (const aExec: TsgcTraderKrakenExec): string;
var
  vOrder: TsgcTraderOrder;
begin
  if aExec.ClOrdId <> '' then
    Exit(DoClientIdFromVenue(aExec.ClOrdId));
  if (aExec.OrderId <> '') and Orders.TryGetByExchangeId(aExec.OrderId, vOrder)
  then
    Exit(vOrder.ClientOrderId);
  // ... an order placed without cl_ord_id (outside sgcTrader): its order id
  Result := aExec.OrderId;
end;

procedure TsgcTraderBroker_KrakenFutures.DoHandlePrivateConn
  (const aRaw: string);
begin
  if aRaw = CS_SGCTRADER_KRAKENF_CONN_UP then
  begin
    FPrivUp := True;
    FPrivReady := False;
    Inc(FPrivConn);
    // ... one ack per channel and the snapshots of this connection
    FPendingAcks := CS_SGCTRADER_KRAKENF_PRIVATE_CHANNELS;
    FSnapExec := False;
    FSnapPos := False;
    FSnapBal := False;
    FRefresh := False;
    FExecSeq := 0;
    // ... a new token for every connection
    FToken := '';
    FTokenMs := 0;
    FTokenBusy := False;
    NotifyPrivateConnected;
    DoRequestToken(True);
  end
  else if aRaw = CS_SGCTRADER_KRAKENF_CONN_DOWN then
  begin
    if not FPrivUp then
      Exit;
    FPrivUp := False;
    FPrivReady := False;
    FPendingAcks := 0;
    FToken := '';
    FTokenMs := 0;
    FRefresh := False;
    // ... the answers of the requests in flight never come: the order
    // ... timeout queries those orders by client order id
    FReqs.Clear;
    DoFailQueries('Kraken Futures: the private stream is down');
    NotifyPrivateDisconnected;
    ReportMessage(bekInfo, '', 'Kraken Futures private stream down');
  end
  else if StartsStr(CS_SGCTRADER_KRAKENF_CONN_CLOSED, aRaw) then
    sgcTraderLog.Info('Kraken Futures',
      'the venue closed the private connection, ' + Copy(aRaw,
      Length(CS_SGCTRADER_KRAKENF_CONN_CLOSED) + 1, MaxInt))
  else if StartsStr(CS_SGCTRADER_KRAKENF_CONN_ERROR, aRaw) then
    ReportMessage(bekError, '', 'Kraken Futures private: ' + Copy(aRaw,
      Length(CS_SGCTRADER_KRAKENF_CONN_ERROR) + 1, MaxInt));
end;

procedure TsgcTraderBroker_KrakenFutures.DoHandlePrivate(const aRaw: string);
var
  vAnswer: TsgcTraderKrakenAnswer;
begin
  case sgcTraderKrakenFuturesPrivateKind(aRaw) of
    kfpExecutions:
      DoHandleExecutions(aRaw);
    kfpPositions:
      DoHandlePositions(aRaw);
    kfpMargin:
      DoHandleMargin(aRaw);
    kfpBalances:
      DoHandleBalances(aRaw);
    kfpAnswer:
      if sgcTraderKrakenParseAnswer(aRaw, vAnswer) then
        DoHandleAnswer(vAnswer);
    kfpNone:
      ReportMessage(bekError, '', 'Kraken Futures private: malformed message');
  end;
end;

procedure TsgcTraderBroker_KrakenFutures.DoHandleAnswer(const aAnswer
  : TsgcTraderKrakenAnswer);
var
  vTrack, vId: string;
  vIds: TArray<string>;
  i: Integer;
begin
  if aAnswer.Method = 'unsubscribe' then
    Exit;
  if aAnswer.Method = 'subscribe' then
  begin
    if not aAnswer.Success then
    begin
      // ... a refresh of executions that overlaps its own unsubscribe
      if Pos('Already subscribed', aAnswer.Error) > 0 then
        Exit;
      // ... the token or the permissions of the key were refused
      NotifyAuthFailed('Kraken Futures refused the private subscribe (' +
        aAnswer.Channel + '): ' + aAnswer.Error);
      Exit;
    end;
    // ... the ack of an executions refresh
    if FPrivReady then
      Exit;
    if (aAnswer.Channel <> 'executions') and (aAnswer.Channel <> 'positions')
      and (aAnswer.Channel <> 'margin') and (aAnswer.Channel <> 'balances') then
      Exit;
    if FPendingAcks > 0 then
      Dec(FPendingAcks);
    DoCheckReady;
    Exit;
  end;
  vTrack := '';
  if FReqs.TryGetValue(aAnswer.ReqId, vTrack) then
    FReqs.Remove(aAnswer.ReqId);
  vIds := nil;
  if Length(vTrack) > 2 then
    vIds := Copy(vTrack, 3, MaxInt).Split([',']);
  vId := '';
  if aAnswer.ClOrdId <> '' then
    vId := DoClientIdFromVenue(aAnswer.ClOrdId);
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
    // ... derivatives answer an empty amend_id
    if aAnswer.Success then
      sgcTraderLog.Info('Kraken Futures', 'amend ' + vId + ' accepted')
    else
      ReportMessage(bekError, '', 'Amend ' + vId + ': ' + aAnswer.Error);
  end
  else if (aAnswer.Method = 'cancel_order') and not aAnswer.Success then
  begin
    for i := 0 to High(vIds) do
      if (Pos('Unknown order', aAnswer.Error) > 0) or
        (Pos('not found', LowerCase(aAnswer.Error)) > 0) then
        DoCancelUnknown(vIds[i], aAnswer.Error)
      else
        ApplyCancelReject(vIds[i], aAnswer.Error);
  end
  else if aAnswer.Method = 'cancel_all' then
  begin
    if aAnswer.Success then
      ReportMessage(bekInfo, '', 'Cancel all: Kraken Futures canceled ' +
        IntToStr(aAnswer.Count) + ' orders, waiting for their final status')
    else
      for i := 0 to High(vIds) do
        ApplyCancelReject(vIds[i], aAnswer.Error);
  end;
end;

procedure TsgcTraderBroker_KrakenFutures.DoHandleExecutions(const aRaw: string);
var
  vExecs: TsgcTraderKrakenExecs;
  vReduce: TArray<Boolean>;
  vExec: TsgcTraderKrakenExec;
  vOrder, vBefore: TsgcTraderOrder;
  vFill: TsgcTraderFill;
  vCid, vSymbol: string;
  vKnown, vIsFill, vIsOrder: Boolean;
  vSkipped, i: Integer;
begin
  if not sgcTraderKrakenParseExecutions(aRaw, vExecs) then
  begin
    ReportMessage(bekError, '', 'Kraken Futures executions: malformed message');
    Exit;
  end;
  vReduce := sgcTraderKrakenFuturesParseReduceOnly(aRaw);
  // ... the sequence of the subscription: a lost message is logged, the
  // ... next connection reconciles
  if not vExecs.IsSnapshot and (FExecSeq > 0) and
    (vExecs.Sequence > FExecSeq + 1) then
    sgcTraderLog.Warn('Kraken Futures', 'executions: sequence ' +
      IntToStr(FExecSeq) + ' followed by ' + IntToStr(vExecs.Sequence));
  if vExecs.Sequence > 0 then
    FExecSeq := vExecs.Sequence;
  if vExecs.IsSnapshot then
  begin
    FSnap.Clear;
    FSnapOpen.Clear;
  end;
  vSkipped := 0;
  for i := 0 to High(vExecs.Items) do
  begin
    vExec := vExecs.Items[i];
    // ... an item without symbol keeps the one of the store copy
    if vExec.Symbol <> '' then
    begin
      if not DoMapSymbol(vExec.Symbol, vSymbol) then
      begin
        Inc(vSkipped);
        Continue;
      end;
      vExec.Symbol := vSymbol;
    end;
    vCid := DoClientIdOf(vExec);
    if vCid = '' then
      Continue;
    vKnown := Orders.TryGetByClientId(vCid, vOrder);
    if not vKnown then
    begin
      vOrder := Default (TsgcTraderOrder);
      vOrder.ClientOrderId := vCid;
    end;
    vBefore := vOrder;
    vIsFill := sgcTraderKrakenMergeExec(vExec, vOrder, vFill);
    // ... the trades of a snapshot may come in any order: a trade never
    // ... takes the order back to an earlier state
    if (vExec.ExecType = 'trade') and
      ((vBefore.Status = tosFilled) or (vOrder.FilledQty < vBefore.FilledQty))
    then
    begin
      vOrder.Status := vBefore.Status;
      vOrder.FilledQty := vBefore.FilledQty;
      vOrder.AvgFillPrice := vBefore.AvgFillPrice;
    end;
    if (i <= High(vReduce)) and vReduce[i] then
      vOrder.ReduceOnly := True;
    vIsOrder := vExec.OrderQty <> '';
    // ... a trade of an order the store does not hold (snap_trades of an
    // ... order closed earlier) gives its fill only
    if (vKnown or vIsOrder) and (vOrder.Symbol <> '') then
      ApplyOrderUpdate(vOrder);
    if vIsFill then
      DoApplyFillOnce(vFill);
    if vExecs.IsSnapshot then
    begin
      // ... snap_orders lists the open orders, snap_trades the last trades
      FSnap.AddOrSetValue(vCid, vOrder);
      if vIsOrder then
        FSnapOpen.AddOrSetValue(vCid, True);
    end;
  end;
  if vSkipped > 0 then
    sgcTraderLog.Info('Kraken Futures', IntToStr(vSkipped) +
      ' executions of instruments outside v1 (not PF_) skipped');
  if vExecs.IsSnapshot then
  begin
    FSnapExec := True;
    FRefresh := False;
    DoResolveQueries;
    DoCheckReady;
  end;
end;

procedure TsgcTraderBroker_KrakenFutures.DoHandlePositions(const aRaw: string);
var
  vPositions: TsgcTraderKrakenFuturesPositions;
  vPos, vOld: TsgcTraderPosition;
  vSymbol: string;
  i: Integer;
begin
  if not sgcTraderKrakenFuturesParsePositions(aRaw, vPositions) then
  begin
    ReportMessage(bekError, '', 'Kraken Futures positions: malformed message');
    Exit;
  end;
  if vPositions.Error <> '' then
    ReportMessage(bekError, '', 'Kraken Futures positions: ' +
      vPositions.Error);
  if vPositions.IsSnapshot then
    FPositions.Clear;
  for i := 0 to High(vPositions.Items) do
  begin
    vPos := vPositions.Items[i];
    if not DoMapSymbol(vPos.Symbol, vSymbol) then
      Continue;
    vPos.Symbol := vSymbol;
    // ... an update without the margin fields keeps the last ones
    if FPositions.TryGetValue(vSymbol, vOld) and (vPos.MarkPrice.Sign = 0) then
    begin
      vPos.MarkPrice := vOld.MarkPrice;
      vPos.LiquidationPrice := vOld.LiquidationPrice;
      vPos.UnrealizedPnL := vOld.UnrealizedPnL;
      vPos.Margin := vOld.Margin;
      vPos.Leverage := vOld.Leverage;
      vPos.MarginMode := vOld.MarginMode;
    end;
    if vPos.Qty.Sign = 0 then
      FPositions.Remove(vSymbol)
    else
      FPositions.AddOrSetValue(vSymbol, vPos);
    if FPrivReady then
      ApplyPosition(vPos);
  end;
  if vPositions.IsSnapshot then
  begin
    FSnapPos := True;
    DoCheckReady;
  end;
end;

procedure TsgcTraderBroker_KrakenFutures.DoHandleMargin(const aRaw: string);
var
  vBalance: TsgcTraderBalance;
begin
  // ... single collateral (inverse) margin is not part of v1
  if not sgcTraderKrakenFuturesParseMargin(aRaw, vBalance) then
    Exit;
  FMargin := vBalance;
  FHasMargin := True;
  if FPrivReady then
    ApplyBalance(vBalance);
end;

procedure TsgcTraderBroker_KrakenFutures.DoHandleBalances(const aRaw: string);
var
  vBalances: TArray<TsgcTraderBalance>;
  vSnapshot: Boolean;
  i: Integer;
begin
  if not sgcTraderKrakenFuturesParseBalances(aRaw, vBalances, vSnapshot) then
  begin
    ReportMessage(bekError, '', 'Kraken Futures balances: malformed message');
    Exit;
  end;
  if vSnapshot then
    FBalances.Clear;
  for i := 0 to High(vBalances) do
  begin
    FBalances.AddOrSetValue(vBalances[i].Asset, vBalances[i]);
    if FPrivReady then
      ApplyBalance(vBalances[i]);
  end;
  if vSnapshot then
  begin
    FSnapBal := True;
    DoCheckReady;
  end;
end;

procedure TsgcTraderBroker_KrakenFutures.DoApplyFillOnce
  (const aFill: TsgcTraderFill);
begin
  // ... engine thread: a trade is applied once, from the push or a snapshot
  if aFill.TradeId <> '' then
  begin
    if FFillIds.ContainsKey(aFill.ExchangeOrderId + ':' + aFill.TradeId) then
      Exit;
    FFillIds.Add(aFill.ExchangeOrderId + ':' + aFill.TradeId, True);
  end;
  ApplyFill(aFill);
end;

procedure TsgcTraderBroker_KrakenFutures.DoReconcile(aGeneration: Integer);
var
  vGen: Integer;
begin
  vGen := aGeneration;
  // ... the snapshots of this connection are the reconcile (see above)
  PostCommand(procedure
    var
      vOrders: TArray<TsgcTraderOrder>;
      vPositions: TArray<TsgcTraderPosition>;
      vBalances: TArray<TsgcTraderBalance>;
      vPair: TPair<string, TsgcTraderOrder>;
      vPos: TsgcTraderPosition;
      vBal: TsgcTraderBalance;
    begin
      vOrders := nil;
      for vPair in FSnap do
        if FSnapOpen.ContainsKey(vPair.Key) and (vPair.Value.Symbol <> '') and
          (vPair.Value.Status in [tosNew, tosPartiallyFilled]) then
          vOrders := vOrders + [vPair.Value];
      vPositions := nil;
      for vPos in FPositions.Values do
        vPositions := vPositions + [vPos];
      vBalances := nil;
      for vBal in FBalances.Values do
        vBalances := vBalances + [vBal];
      if FHasMargin then
        vBalances := vBalances + [FMargin];
      FSnapFresh := True;
      try
        CompleteReconcile(vGen, True, vOrders, vPositions, vBalances);
      finally
        FSnapFresh := False;
      end;
    end);
end;

procedure TsgcTraderBroker_KrakenFutures.DoSendOrder(const aOrder
  : TsgcTraderOrder);
var
  vInstrument: TsgcTraderInstrument;
  vOrder: TsgcWSKrakenV2Order;
begin
  // ... raises for an order the venue cannot place: the base rejects it
  if not Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aOrder.Symbol);
  if not(aOrder.OrderType in [totMarket, totLimit]) then
    raise EsgcTraderBroker.Create
      ('Kraken Futures: market and limit orders only');
  // ... add_order documents gtc and ioc for derivatives
  if aOrder.TimeInForce = ttfFOK then
    raise EsgcTraderBroker.Create
      ('Kraken Futures: no FOK on the unified socket, use IOC');
  if not DoCanTrade then
    raise EsgcTraderBroker.Create
      ('Kraken Futures: the private stream is not ready');
  vOrder := TsgcWSKrakenV2Order.Create;
  try
    vOrder.Symbol := vInstrument.NativeSymbol;
    if aOrder.Side = tsBuy then
      vOrder.Side := kosBuy
    else
      vOrder.Side := kosSell;
    vOrder.OrderQty := aOrder.Qty.ToString;
    vOrder.ClOrdId := DoVenueId(aOrder.ClientOrderId);
    vOrder.ReduceOnly := aOrder.ReduceOnly;
    if aOrder.OrderType = totMarket then
      vOrder.OrderType := kotMarket
    else
    begin
      vOrder.OrderType := kotLimit;
      vOrder.LimitPrice := aOrder.Price.ToString;
      case aOrder.TimeInForce of
        ttfIOC:
          vOrder.TimeInForce := 'ioc';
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

procedure TsgcTraderBroker_KrakenFutures.DoSendAmend(const aOrder
  : TsgcTraderOrder; const aNewPrice, aNewQty: TsgcTraderDecimal);
var
  vPrice, vQty: string;
  vPostOnly: Boolean;
begin
  if not DoCanTrade then
    raise EsgcTraderBroker.Create
      ('Kraken Futures: the private stream is not ready');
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
    DoTradingWS.AmendOrderByClOrdId(DoVenueId(aOrder.ClientOrderId), vQty,
      vPrice, '', '', vPostOnly);
  DoTrack('m', [aOrder.ClientOrderId]);
end;

procedure TsgcTraderBroker_KrakenFutures.DoSendCancel
  (const aOrder: TsgcTraderOrder);
var
  vId: string;
begin
  vId := aOrder.ClientOrderId;
  if not DoCanTrade then
  begin
    PostCommand(procedure
      begin
        ApplyCancelReject(vId,
          'Kraken Futures: the private stream is not ready');
      end);
    Exit;
  end;
  // ... an order placed without cl_ord_id is canceled by its order id
  if (aOrder.ExchangeOrderId <> '') and
    (aOrder.ClientOrderId = aOrder.ExchangeOrderId) then
    DoTradingWS.CancelOrder([aOrder.ExchangeOrderId])
  else
    DoTradingWS.CancelOrderByClOrdId([DoVenueId(aOrder.ClientOrderId)]);
  DoTrack('c', [vId]);
end;

function TsgcTraderBroker_KrakenFutures.DoSendCancelAll(const aSymbol: string;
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
    // ... every open derivatives order: cancel_all has no symbol filter
    vIds := nil;
    for i := 0 to High(aOrders) do
      vIds := vIds + [aOrders[i].ClientOrderId];
    DoTradingWS.CancelAll;
    DoTrack('x', vIds);
    Exit;
  end;
  // ... one symbol: a cancel_order per order; the executions channel
  // ... reports every final status
  for i := 0 to High(aOrders) do
    DoSendCancel(aOrders[i]);
end;

procedure TsgcTraderBroker_KrakenFutures.DoQueryOrder
  (const aOrder: TsgcTraderOrder);
begin
  DoQuery(aOrder.ClientOrderId, False);
end;

procedure TsgcTraderBroker_KrakenFutures.DoQuery(const aClientOrderId: string;
aAfterCancel: Boolean);
begin
  // ... inside CompleteReconcile the snapshot of this connection is fresh
  if FSnapFresh then
  begin
    DoResolveQuery(aClientOrderId, aAfterCancel);
    Exit;
  end;
  if not DoCanTrade then
  begin
    ApplyQueryFailed(aClientOrderId,
      'Kraken Futures: the private stream is not ready');
    Exit;
  end;
  FQueries.AddOrSetValue(aClientOrderId, aAfterCancel);
  if FRefresh then
    Exit;
  // ... a fresh executions snapshot answers every query waiting for it
  FRefresh := True;
  try
    DoWritePrivate('unsubscribe', 'executions');
    DoWritePrivate('subscribe', 'executions');
  except
    on E: Exception do
    begin
      FRefresh := False;
      DoFailQueries('Kraken Futures executions refresh: ' + E.Message);
    end;
  end;
end;

procedure TsgcTraderBroker_KrakenFutures.DoResolveQuery(const aClientOrderId
  : string; aAfterCancel: Boolean);
var
  vOrder: TsgcTraderOrder;
begin
  if not FSnap.TryGetValue(aClientOrderId, vOrder) or (vOrder.Symbol = '') then
  begin
    if aAfterCancel then
      DoCancelNotFound(aClientOrderId)
    else
      ApplyOrderNotFound(aClientOrderId,
        'Not found at Kraken Futures (not open, no recent trade)');
    Exit;
  end;
  // ... snap_orders lists every open order: an order seen only in its
  // ... trades is no longer open
  if not FSnapOpen.ContainsKey(aClientOrderId) and
    not(vOrder.Status in [tosFilled, tosCanceled, tosRejected, tosExpired]) then
  begin
    vOrder.Status := tosCanceled;
    vOrder.RejectReason := 'not open at Kraken Futures';
  end;
  ApplyOrderUpdate(vOrder);
  if aAfterCancel and (vOrder.Status in [tosFilled, tosCanceled, tosRejected,
    tosExpired]) then
    ReportMessage(bekInfo, vOrder.Symbol, 'cancel: ' + aClientOrderId +
      ' already final');
end;

procedure TsgcTraderBroker_KrakenFutures.DoResolveQueries;
var
  vPairs: TArray<TPair<string, Boolean>>;
  i: Integer;
begin
  if FQueries.Count = 0 then
    Exit;
  vPairs := FQueries.ToArray;
  FQueries.Clear;
  for i := 0 to High(vPairs) do
    DoResolveQuery(vPairs[i].Key, vPairs[i].Value);
end;

procedure TsgcTraderBroker_KrakenFutures.DoFailQueries(const aReason: string);
var
  vPairs: TArray<TPair<string, Boolean>>;
  i: Integer;
begin
  if FQueries.Count = 0 then
    Exit;
  vPairs := FQueries.ToArray;
  FQueries.Clear;
  for i := 0 to High(vPairs) do
    ApplyQueryFailed(vPairs[i].Key, aReason);
end;

procedure TsgcTraderBroker_KrakenFutures.DoCancelUnknown(const aClientOrderId,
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
  sgcTraderLog.Warn('Kraken Futures', vText);
  ReportMessage(bekInfo, vOrder.Symbol, vText);
  // ... back to the open status without a message, the query sets the final
  ApplyCancelReject(aClientOrderId, '');
  DoQuery(aClientOrderId, True);
end;

procedure TsgcTraderBroker_KrakenFutures.DoCancelNotFound
  (const aClientOrderId: string);
var
  vOrder: TsgcTraderOrder;
begin
  // ... final so long ago that no snapshot lists it
  if not Orders.TryGetByClientId(aClientOrderId, vOrder) or
    (vOrder.Status in [tosFilled, tosCanceled, tosRejected, tosExpired]) then
    Exit;
  vOrder.Status := tosCanceled;
  ApplyOrderUpdate(vOrder);
  ReportMessage(bekInfo, vOrder.Symbol, 'cancel: ' + aClientOrderId +
    ' already final (not found)');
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

function TsgcTraderBroker_KrakenFutures.DoDropPublic: Boolean;
begin
  Result := True;
  // ... a replay has no socket: the down item its OnDisconnect pushes
  if Offline then
  begin
    PushInbound(CS_SGCTRADER_KRAKENF_CH_PUBLIC_CONN, Clock.LocalNow,
      CS_SGCTRADER_KRAKENF_CONN_DOWN, False);
    Exit;
  end;
  // ... the socket closes under the client and its WatchDog reconnects;
  // ... a connection already down is reconnecting
  if (FSink <> nil) and (FSink.FClient <> nil) then
    DoDropConnection(FSink.FClient);
end;

function TsgcTraderBroker_KrakenFutures.DoPublicKeepAliveMs: Int64;
begin
  // ... a quiet book stays silent: the heartbeat of the venue reaches the
  // ... engine. Measured 2026-11-28 (the docs state no cadence): every 1 s on
  // ... the unified host once any channel is subscribed, every 10 s on the
  // ... Futures v1 heartbeat feed
  Result := 10000;
end;

end.
