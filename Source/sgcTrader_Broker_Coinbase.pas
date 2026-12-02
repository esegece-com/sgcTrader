{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Broker_Coinbase;

{$I sgcVer.inc}
{ Coinbase Advanced Trade adapter, SPOT ONLY: the INTX perpetuals ended on
  2026-10-01 (https://docs.cdp.coinbase.com/coinbase-app/introduction/changelog.md).
  Capabilities: bcSpot, bcAmend (POST /orders/edit); no bracket orders
  (TsgcTraderOrder has no take profit or stop loss fields)
  (attached TP/SL); no perpetuals, no testnet or demo (the sandbox answers
  static bodies), no WebSocket order entry, no leverage or margin mode.

  Public half (this unit): one market connection
  wss://advanced-trade-ws.coinbase.com (TsgcWS_API_Coinbase, raw messages)
  with heartbeats, level2, market_trades, ticker and candles, one channel
  per subscribe frame and every product of that channel in it, at most
  CS_SGCTRADER_COINBASE_WS_FRAMES frames a second (the venue allows 8
  unauthenticated messages a second per IP). Public REST through the /market
  endpoints of TsgcHTTP_API_Coinbase_Rest, no key: products (spot only, the
  rest skipped and counted) and candles (newest first on the wire, at most
  CS_SGCTRADER_COINBASE_CANDLES_PAGE buckets per request, paged back by the
  window because buckets without trades are left out).

  Books: bspNone. sequence_num is one counter per connection over every
  channel (heartbeats and subscriptions included), so the adapter checks it
  per connection: seq = last + 1 goes on, seq <= last is ignored, a bigger
  one is a gap and every book of the connection is reset and resubscribed
  (unsubscribe and subscribe level2 give a new snapshot); its updates are
  dropped until that snapshot. heartbeats is always subscribed: it keeps
  quiet channels open and moves the sequence. The snapshot is the full book.

  Unified books: a product with an alias (BTC-USDC, alias BTC-USD) streams
  through the alias; one wire subscription serves every symbol of it and a
  symbol that joins a book already streaming resubscribes it for a
  snapshot.

  Candles: the candles channel has 5 minute buckets only, so stCandles
  streams ti5m; the other intervals load their history over REST.

  Private half: the user connection wss://advanced-trade-ws-user.coinbase.com
  (UserEndpoint) with heartbeats and the user channel (a fresh JWT per
  subscribe, signed by the library), REST orders through
  TsgcHTTP_API_Coinbase_Rest with exact strings: PlaceNewOrder (market,
  limit GTC, post only, IOC, FOK, stop limit GTC), the native EditOrder
  (bcAmend, never cancel and replace), batch_cancel (cancel all is the
  batch cancel of the reconciled open orders). The user channel has no
  fill event: a cumulative quantity larger than the fills applied (user
  channel, reconcile or query by client order id) fetches every page of
  the fills of the order, a repeated trade id dropped, so fills made while
  the user channel was down arrive too (commission in the quote asset). The reconcile after every private
  (re)connect reads the open orders and the accounts (available and hold)
  page by page and the fee tier, whose maker and taker rates replace the
  defaults. Query by client order id: list orders has no such filter, so
  the order by its id when known, else the newest orders of its product.
  Spot only: no positions, no reduce only. Brackets: the library has the
  attached TP/SL, TsgcTraderOrder has no field for them yet. }

interface

uses
  System.SysUtils, System.Classes, System.SyncObjs, System.StrUtils,
  System.Generics.Collections,
  // sgc
  sgcWebSocket_Types, sgcWebSocket_Classes, sgcWebSocket,
  sgcWebSocket_API_Coinbase, sgcHTTP_API, sgcHTTP_API_Coinbase,
  sgcTrader_Decimal, sgcTrader_Types, sgcTrader_Instruments,
  sgcTrader_OrderBook, sgcTrader_Candles, sgcTrader_RateLimit, sgcTrader_Clock,
  sgcTrader_Broker, sgcTrader_Timeouts, sgcTrader_Coinbase_Parse, sgcTrader_Log;

const
  CS_SGCTRADER_COINBASE_BROKER_ID = 'coinbase';
  CS_SGCTRADER_COINBASE_CLORDID_MAX = 36;
  CS_SGCTRADER_COINBASE_BOOK_CAPACITY = 1024;
  CS_SGCTRADER_COINBASE_CH_PUBLIC = 'pub';
  CS_SGCTRADER_COINBASE_CH_PUBLIC_CONN = 'pubconn';
  CS_SGCTRADER_COINBASE_CONN_UP = 'up';
  CS_SGCTRADER_COINBASE_CONN_DOWN = 'down';
  CS_SGCTRADER_COINBASE_CONN_ERROR = 'error ';
  CS_SGCTRADER_COINBASE_CONN_CLOSED = 'closed ';
  CS_SGCTRADER_COINBASE_BUCKET_PUBLIC = 'public';
  CS_SGCTRADER_COINBASE_RATE_PUBLIC = 8;
  CS_SGCTRADER_COINBASE_RATE_WINDOW_MS = 1000;
  CS_SGCTRADER_COINBASE_WS_FRAMES = 6;
  CS_SGCTRADER_COINBASE_WS_WINDOW_MS = 1000;
  CS_SGCTRADER_COINBASE_PATH_PRODUCTS = '/api/v3/brokerage/market/products';
  CS_SGCTRADER_COINBASE_CH_PRIVATE = 'priv';
  CS_SGCTRADER_COINBASE_CH_PRIVATE_CONN = 'privconn';
  CS_SGCTRADER_COINBASE_CH_USER = 'user';
  CS_SGCTRADER_COINBASE_BUCKET_PRIVATE = 'private';
  CS_SGCTRADER_COINBASE_RATE_PRIVATE = 10;
  CS_SGCTRADER_COINBASE_LIST_LIMIT = 250;
  CS_SGCTRADER_COINBASE_MAX_PAGES = 40;
  CS_SGCTRADER_COINBASE_CANCEL_BATCH_MAX = 100;

type
  TsgcTraderBroker_Coinbase = class(TsgcTraderBroker)
  private type
    { a stream of one symbol and the wire subscription it uses }
    TStreamEntry = record
      Symbol: string;
      WireKey: string;
    end;

    { one wire subscription (channel and product), shared by the symbols
      that stream from it }
    TWireEntry = record
      Channel: string;
      StreamId: string;
      Refs: Integer;
      Sent: Boolean;
      AwaitSnapshot: Boolean;
    end;

    { owns the client and its API component; its socket events reach the
      engine only while its generation is the current one }
    TSink = class
    private
      FBroker: TsgcTraderBroker_Coinbase;
      FWS: TsgcWS_API_Coinbase;
      FClient: TsgcWebSocketClient;
      FGeneration: Integer;
      FPrivate: Boolean;
      function DoCurrent: Boolean;
      function DoConnChannel: string;
      function DoDataChannel: string;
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
    FGen: Integer;
    FUp: Boolean;
    FRetired: TsgcTraderRetiredSinks;
    { Channel|Symbol }
    FStreams: TDictionary<string, TStreamEntry>;
    { Channel|StreamId }
    FWire: TDictionary<string, TWireEntry>;
    FDropped: TList<TWireEntry>;
    FMarkets: TList<TsgcTraderCoinbaseMarket>;
    { product id to the product of its unified book }
    FAliases: TDictionary<string, string>;
    FBook: TsgcTraderCoinbaseBook;
    FTrades: TArray<TsgcTraderTrade>;
    FCandles: TArray<TsgcTraderCandle>;
    FLastSeq: Int64;
    FHeartbeats: Boolean;
    FAwaiting: Integer;
    FFrameWindow: Int64;
    FFrames: Integer;
    FCandleNote: Boolean;
    function DoCost(const aBucket: string; aCount: Integer = 1)
      : TsgcTraderRateCost;
    function DoFetchPublic(aClient: TObject; const aKey: string;
      const aFetch: TFunc<TsgcHTTP_API_Coinbase_Rest, string>): string;
    function DoErrorText(E: Exception): string;
    function DoRestError(const aWhat, aSymbol: string): TsgcTraderRestError;
    procedure DoCandlePage(const aSymbol, aProductId: string;
      aInterval: TsgcTraderInterval; const aGranularity: string;
      aEndTimeMs: Int64; aRemaining: Integer);
    function DoCreateSink(aPrivate: Boolean): TSink;
    procedure DoRetire;
    procedure DoSocketPush(const aChannel, aRaw: string);
    function DoStreamIdOf(const aProductId: string): string;
    function DoStreamChannel(aStream: TsgcTraderStream;
      aInterval: TsgcTraderInterval): string;
    function DoHasStream(const aChannel, aSymbol: string): Boolean;
    procedure DoEnsureMarket(const aInstrument: TsgcTraderInstrument;
      const aStreamId: string);
    procedure DoResyncWire(const aWireKey: string);
    procedure DoSnapshotArrived(const aStreamId: string);
    function DoIsAwaiting(const aStreamId: string): Boolean;
    procedure DoConnectionGap(aExpected, aGot: Int64);
    procedure DoResetSent;
    function DoSendFrame(const aFrame: string): Boolean;
    procedure DoFlush;
    procedure DoHandleL2(const aRaw: string;
      const aRoute: TsgcTraderCoinbaseRoute);
    procedure DoHandleMarketData(const aRaw: string);
    procedure DoHandleConn(const aRaw: string);
  private
    FPrivSink: TSink;
    FPrivGen: Integer;
    FPrivUp: Boolean;
    FPrivReady: Boolean;
    FCredLock: TCriticalSection;
    FApiKey: string;
    FApiSecret: string;
    FMakerFee: TsgcTraderDecimal;
    FTakerFee: TsgcTraderDecimal;
    FHasFees: Boolean;
    { trade ids of the fills already applied }
    FFillIds: TDictionary<string, Boolean>;
    { sum of the fill quantities applied, by exchange order id }
    FFillQty: TDictionary<string, TsgcTraderDecimal>;
    procedure DoCredentials(aRest: TObject);
    function DoFetchPrivate(aClient: TObject; const aKey: string;
      const aFetch: TFunc<TsgcHTTP_API_Coinbase_Rest, string>): string;
    function DoIsDefinite(E: Exception): Boolean;
    function DoIsKeyError(E: Exception): Boolean;
    procedure DoPenalize(E: Exception);
    procedure DoOrderError(const aClientOrderId, aSymbol: string; E: Exception);
    procedure DoRetirePrivate;
    procedure DoSubscribePrivate;
    procedure DoHandlePrivateConn(const aRaw: string);
    procedure DoHandlePrivate(const aRaw: string);
    procedure DoApplyUserOrder(const aUpdate: TsgcTraderCoinbaseOrderUpdate);
    procedure DoFetchFills(const aOrderId, aClientOrderId, aSymbol: string);
    procedure DoCheckFills(const aOrder: TsgcTraderOrder);
    procedure DoApplyFees;
    procedure DoCancelIds(const aOrders: TArray<TsgcTraderOrder>);
    procedure DoCancelUnknown(const aClientOrderId, aReason: string);
    procedure DoCancelNotFound(const aClientOrderId, aSymbol: string);
    procedure DoQueryByClientId(const aOrder: TsgcTraderOrder;
      aAfterCancel: Boolean);
  protected
    procedure DoConnectPublic; override;
    procedure DoConnectPrivate; override;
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
    procedure DoReconcile(aGeneration: Integer); override;
    procedure DoSendOrder(const aOrder: TsgcTraderOrder); override;
    procedure DoSendCancel(const aOrder: TsgcTraderOrder); override;
    procedure DoQueryOrder(const aOrder: TsgcTraderOrder); override;
    procedure DoSendAmend(const aOrder: TsgcTraderOrder;
      const aNewPrice, aNewQty: TsgcTraderDecimal); override;
    function DoSendCancelAll(const aSymbol: string;
      const aOrders: TArray<TsgcTraderOrder>): Boolean; override;
  public
    constructor Create(const aBrokerId, aProfile: string;
      const aTimeSource: TsgcTraderTimeSource = nil);
    destructor Destroy; override;
    function SupportedOrderKinds: TsgcTraderOrderKinds; override;
    { the CDP key name and its EC private key (PEM); never logged }
    procedure SetCredentials(const aApiKey, aApiSecret: string);
  end;

  { the REST order of aOrder; raises EsgcTraderBroker for an order Coinbase
    spot cannot take }
procedure sgcTraderCoinbaseOrderToRest(const aOrder: TsgcTraderOrder;
  const aProductId: string; aRest: TsgcHTTPCoinbaseOrder);

implementation

uses
  sgcWebSocket_Client_Base, sgcWebSocket_Classes_Indy, sgcTrader_Broker_Binance;

const
  CS_COINBASE_QUIESCE_MS = 30000;
  CS_COINBASE_CHANNELS: array [0 .. 3] of string =
    (CS_SGCTRADER_COINBASE_CH_LEVEL2, CS_SGCTRADER_COINBASE_CH_MARKET_TRADES,
    CS_SGCTRADER_COINBASE_CH_TICKER, CS_SGCTRADER_COINBASE_CH_CANDLES);

type
  { NotifyEvents and RawMessages are protected in the component }
  TsgcTraderCoinbaseWS = class(TsgcWS_API_Coinbase)
  public
    property NotifyEvents;
    property RawMessages;
  end;

  { the client of a sink: TsgcTraderWSClient tracks its start and stop
    requests }
  TsgcTraderCoinbaseClient = class(TsgcTraderWSClient)
  end;

  TsgcTraderCoinbaseLevels = array [0 .. $FFFFFF] of TsgcTraderBookLevel;
  PsgcTraderCoinbaseLevels = ^TsgcTraderCoinbaseLevels;

  { TsgcTraderBroker_Coinbase.TSink }

destructor TsgcTraderBroker_Coinbase.TSink.Destroy;
begin
  if FClient <> nil then
  begin
    FClient.WatchDog.Enabled := False;
    // ... a start or stop thread may still be queued or connecting
    TsgcTraderWSClient(FClient).WaitIdle(CS_COINBASE_QUIESCE_MS);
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

function TsgcTraderBroker_Coinbase.TSink.DoCurrent: Boolean;
begin
  if FPrivate then
    Result := FGeneration = FBroker.FPrivGen
  else
    Result := FGeneration = FBroker.FGen;
end;

function TsgcTraderBroker_Coinbase.TSink.DoConnChannel: string;
begin
  if FPrivate then
    Result := CS_SGCTRADER_COINBASE_CH_PRIVATE_CONN
  else
    Result := CS_SGCTRADER_COINBASE_CH_PUBLIC_CONN;
end;

function TsgcTraderBroker_Coinbase.TSink.DoDataChannel: string;
begin
  if FPrivate then
    Result := CS_SGCTRADER_COINBASE_CH_PRIVATE
  else
    Result := CS_SGCTRADER_COINBASE_CH_PUBLIC;
end;

procedure TsgcTraderBroker_Coinbase.TSink.DoPush(const aChannel, aRaw: string);
begin
  if DoCurrent then
    FBroker.DoSocketPush(aChannel, aRaw);
end;

procedure TsgcTraderBroker_Coinbase.TSink.DoStart;
begin
  TsgcTraderWSClient(FClient).Request(True);
end;

procedure TsgcTraderBroker_Coinbase.TSink.DoStop;
begin
  TsgcTraderWSClient(FClient).Request(False);
end;

function TsgcTraderBroker_Coinbase.TSink.DoStopped: Boolean;
begin
  // ... Active reads the connection pointer of the client, it does not
  // ... touch the socket
  Result := (FClient = nil) or (TsgcTraderWSClient(FClient).Idle and
    not FClient.Active);
end;

procedure TsgcTraderBroker_Coinbase.TSink.OnConnect
  (Connection: TsgcWSConnection);
begin
  if DoCurrent then
    DoPush(DoConnChannel, CS_SGCTRADER_COINBASE_CONN_UP)
  else
    DoStop;
end;

procedure TsgcTraderBroker_Coinbase.TSink.OnDisconnect
  (Connection: TsgcWSConnection; Code: Integer);
begin
  DoPush(DoConnChannel, CS_SGCTRADER_COINBASE_CONN_DOWN);
end;

procedure TsgcTraderBroker_Coinbase.TSink.OnMessage
  (Connection: TsgcWSConnection; const Text: string);
begin
  DoPush(DoDataChannel, Text);
end;

procedure TsgcTraderBroker_Coinbase.TSink.OnError(Connection: TsgcWSConnection;
  const Error: string);
begin
  DoPush(DoConnChannel, CS_SGCTRADER_COINBASE_CONN_ERROR + Error);
end;

procedure TsgcTraderBroker_Coinbase.TSink.OnException
  (Connection: TsgcWSConnection; E: Exception);
begin
  DoPush(DoConnChannel, sgcTraderSocketExceptionItem(E,
    CS_SGCTRADER_COINBASE_CONN_ERROR, CS_SGCTRADER_COINBASE_CONN_CLOSED));
end;

procedure TsgcTraderBroker_Coinbase.TSink.OnBeforeWatchDog(Sender: TObject;
  var Handled: Boolean);
begin
  Handled := True;
  if DoCurrent and not FClient.Active then
    DoStart;
end;

{ TsgcTraderBroker_Coinbase }

constructor TsgcTraderBroker_Coinbase.Create(const aBrokerId, aProfile: string;
  const aTimeSource: TsgcTraderTimeSource);
begin
  inherited Create(aBrokerId, aProfile, aTimeSource);
  SetCapabilities([bcSpot, bcAmend], CS_SGCTRADER_COINBASE_CLORDID_MAX);
  RateLimiter.AddBucket(CS_SGCTRADER_COINBASE_BUCKET_PUBLIC,
    CS_SGCTRADER_COINBASE_RATE_PUBLIC, CS_SGCTRADER_COINBASE_RATE_WINDOW_MS);
  FRetired := TsgcTraderRetiredSinks.Create;
  FStreams := TDictionary<string, TStreamEntry>.Create;
  FWire := TDictionary<string, TWireEntry>.Create;
  FDropped := TList<TWireEntry>.Create;
  FMarkets := TList<TsgcTraderCoinbaseMarket>.Create;
  FAliases := TDictionary<string, string>.Create;
  FBook.Init(CS_SGCTRADER_COINBASE_BOOK_CAPACITY);
  FLastSeq := -1;
  FCredLock := TCriticalSection.Create;
  FFillIds := TDictionary<string, Boolean>.Create;
  FFillQty := TDictionary<string, TsgcTraderDecimal>.Create;
  RateLimiter.AddBucket(CS_SGCTRADER_COINBASE_BUCKET_PRIVATE,
    CS_SGCTRADER_COINBASE_RATE_PRIVATE, CS_SGCTRADER_COINBASE_RATE_WINDOW_MS);
end;

destructor TsgcTraderBroker_Coinbase.Destroy;
begin
  inherited;
  DoRetire;
  DoRetirePrivate;
  FRetired.Free;
  FFillIds.Free;
  FFillQty.Free;
  FCredLock.Free;
  FAliases.Free;
  FMarkets.Free;
  FDropped.Free;
  FWire.Free;
  FStreams.Free;
end;

function TsgcTraderBroker_Coinbase.DoCost(const aBucket: string;
  aCount: Integer): TsgcTraderRateCost;
begin
  Result := TsgcTraderRateCost.Create(aBucket, aCount);
end;

function TsgcTraderBroker_Coinbase.DoFetchPublic(aClient: TObject;
  const aKey: string; const aFetch: TFunc<TsgcHTTP_API_Coinbase_Rest,
  string>): string;
var
  vFetch: TFunc<TsgcHTTP_API_Coinbase_Rest, string>;
  vError: TsgcTraderCoinbaseError;
begin
  vFetch := aFetch;
  Result := FetchRest(aClient, aKey, function(aRestClient: TObject): string
    begin
      try
        Result := vFetch(TsgcHTTP_API_Coinbase_Rest(aRestClient));
      except
        on E: EsgcHTTPAPIProtocolException do
          raise EsgcTraderBrokerHttp.Create(E.ErrorCode, E.RetryAfterMs,
            E.ErrorMessage);
      end;
    end);
  if sgcTraderCoinbaseParseError(Result, vError) then
    raise EsgcTraderBroker.CreateFmt('Coinbase %s %s',
      [vError.Error, vError.Message]);
end;

function TsgcTraderBroker_Coinbase.DoErrorText(E: Exception): string;
begin
  if E is EsgcTraderBrokerHttp then
    Result := 'HTTP ' + IntToStr(EsgcTraderBrokerHttp(E).Status) + ' ' +
      Copy(EsgcTraderBrokerHttp(E).Body, 1, 200)
  else
    Result := E.Message;
end;

function TsgcTraderBroker_Coinbase.DoRestError(const aWhat, aSymbol: string)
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

function TsgcTraderBroker_Coinbase.DoCreateSink(aPrivate: Boolean): TSink;
var
  vClient: TsgcTraderCoinbaseClient;
  vWS: TsgcTraderCoinbaseWS;
begin
  Result := TSink.Create;
  try
    Result.FBroker := Self;
    Result.FPrivate := aPrivate;
    if aPrivate then
      Result.FGeneration := TInterlocked.Increment(FPrivGen)
    else
      Result.FGeneration := TInterlocked.Increment(FGen);
    vClient := TsgcTraderCoinbaseClient.Create(nil);
    Result.FClient := vClient;
    vWS := TsgcTraderCoinbaseWS.Create(nil);
    Result.FWS := vWS;
    vClient.OnConnect := Result.OnConnect;
    vClient.OnDisconnect := Result.OnDisconnect;
    vClient.OnMessage := Result.OnMessage;
    vClient.OnError := Result.OnError;
    vClient.OnException := Result.OnException;
    vClient.OnBeforeWatchDog := Result.OnBeforeWatchDog;
    vClient.NotifyEvents := neNoSync;
    // SChannel as the other adapters: the app ships no OpenSSL libraries
    vClient.TLSOptions.IOHandler := iohSChannel;
    sgcTraderSetConnectTimeouts(vClient);
    sgcTraderBinanceSetWatchDog(vClient.WatchDog);
    vWS.NotifyEvents := neNoSync;
    // ... the client OnMessage sees every text, l2_data included
    vWS.RawMessages := True;
    vWS.Coinbase.UserEndpoint := aPrivate;
    // ... the adapter owns the subscription list and sends it after every up
    vWS.Coinbase.Resubscribe := False;
    vWS.Client := vClient;
  except
    Result.Free;
    raise;
  end;
end;

procedure TsgcTraderBroker_Coinbase.DoRetire;
var
  vSink: TSink;
begin
  vSink := FSink;
  if vSink = nil then
    Exit;
  FSink := nil;
  TInterlocked.Increment(FGen);
  vSink.FClient.WatchDog.Enabled := False;
  vSink.DoStop;
  FRetired.Add(vSink, vSink.DoStopped);
end;

procedure TsgcTraderBroker_Coinbase.DoSocketPush(const aChannel, aRaw: string);
begin
  PushInbound(aChannel, Clock.LocalNow, aRaw,
    (aChannel = CS_SGCTRADER_COINBASE_CH_PRIVATE) or
    (aChannel = CS_SGCTRADER_COINBASE_CH_PRIVATE_CONN));
end;

procedure TsgcTraderBroker_Coinbase.DoConnectPublic;
begin
  if FSink = nil then
    FSink := DoCreateSink(False);
  // ... returns at once: every outcome comes back as a pubconn item
  FSink.DoStart;
end;

procedure TsgcTraderBroker_Coinbase.DoConnectPrivate;
begin
  // ... the up item subscribes heartbeats and user (DoHandlePrivateConn)
  if FPrivSink = nil then
    FPrivSink := DoCreateSink(True);
  FPrivSink.DoStart;
end;

procedure TsgcTraderBroker_Coinbase.DoDisconnect;
begin
  DoRetire;
  DoRetirePrivate;
  FUp := False;
  FPrivUp := False;
  FPrivReady := False;
  DoResetSent;
end;

function TsgcTraderBroker_Coinbase.DoStreamIdOf(const aProductId
  : string): string;
begin
  if not FAliases.TryGetValue(aProductId, Result) or (Result = '') then
    Result := aProductId;
end;

function TsgcTraderBroker_Coinbase.DoStreamChannel(aStream: TsgcTraderStream;
aInterval: TsgcTraderInterval): string;
begin
  case aStream of
    stBook:
      Result := CS_SGCTRADER_COINBASE_CH_LEVEL2;
    stTrades:
      Result := CS_SGCTRADER_COINBASE_CH_MARKET_TRADES;
    stTicker:
      Result := CS_SGCTRADER_COINBASE_CH_TICKER;
  else
    if aInterval = ti5m then
      Result := CS_SGCTRADER_COINBASE_CH_CANDLES
    else
      Result := '';
  end;
end;

function TsgcTraderBroker_Coinbase.DoHasStream(const aChannel,
  aSymbol: string): Boolean;
begin
  Result := FStreams.ContainsKey(aChannel + '|' + aSymbol);
end;

procedure TsgcTraderBroker_Coinbase.DoEnsureMarket(const aInstrument
  : TsgcTraderInstrument; const aStreamId: string);
var
  vMarket: TsgcTraderCoinbaseMarket;
  vSymbol: string;
  i: Integer;
begin
  vSymbol := aInstrument.Symbol.ToString;
  for i := 0 to FMarkets.Count - 1 do
    if FMarkets.List[i].Symbol = vSymbol then
      Exit;
  if not vMarket.Init(aInstrument, aStreamId) then
    raise EsgcTraderBroker.Create('invalid price or size grid of ' + vSymbol);
  FMarkets.Add(vMarket);
end;

procedure TsgcTraderBroker_Coinbase.DoSubscribe(const aSymbol: string;
aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vInstrument: TsgcTraderInstrument;
  vStream: TsgcTraderStream;
  vEntry: TStreamEntry;
  vWire: TWireEntry;
  vChannel, vStreamId, vKey: string;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) or
    (vInstrument.NativeSymbol = '') then
    raise EsgcTraderBroker.Create('unknown instrument ' + aSymbol);
  vStreamId := DoStreamIdOf(vInstrument.NativeSymbol);
  DoEnsureMarket(vInstrument, vStreamId);
  for vStream := Low(TsgcTraderStream) to High(TsgcTraderStream) do
  begin
    if not(vStream in aStreams) then
      Continue;
    vChannel := DoStreamChannel(vStream, aInterval);
    if vChannel = '' then
    begin
      if not FCandleNote then
      begin
        FCandleNote := True;
        ReportMessage(bekInfo, aSymbol, 'Coinbase streams 5m candles only, ' +
          'the other intervals load their history over REST');
      end;
      Continue;
    end;
    vKey := vChannel + '|' + aSymbol;
    if FStreams.ContainsKey(vKey) then
      Continue;
    vEntry.Symbol := aSymbol;
    vEntry.WireKey := vChannel + '|' + vStreamId;
    FStreams.Add(vKey, vEntry);
    if FWire.TryGetValue(vEntry.WireKey, vWire) then
      Inc(vWire.Refs)
    else
    begin
      vWire := Default (TWireEntry);
      vWire.Channel := vChannel;
      vWire.StreamId := vStreamId;
      vWire.Refs := 1;
    end;
    FWire.AddOrSetValue(vEntry.WireKey, vWire);
    // ... a symbol that joins a unified book already streaming needs a
    // ... snapshot of its own
    if (vChannel = CS_SGCTRADER_COINBASE_CH_LEVEL2) and (vWire.Refs > 1) then
      DoResyncWire(vEntry.WireKey);
  end;
end;

procedure TsgcTraderBroker_Coinbase.DoUnsubscribe(const aSymbol: string;
aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vStream: TsgcTraderStream;
  vEntry: TStreamEntry;
  vWire: TWireEntry;
  vChannel, vKey: string;
begin
  for vStream := Low(TsgcTraderStream) to High(TsgcTraderStream) do
  begin
    if not(vStream in aStreams) then
      Continue;
    vChannel := DoStreamChannel(vStream, aInterval);
    vKey := vChannel + '|' + aSymbol;
    if (vChannel = '') or not FStreams.TryGetValue(vKey, vEntry) then
      Continue;
    FStreams.Remove(vKey);
    if not FWire.TryGetValue(vEntry.WireKey, vWire) then
      Continue;
    Dec(vWire.Refs);
    if vWire.Refs > 0 then
    begin
      FWire[vEntry.WireKey] := vWire;
      Continue;
    end;
    FWire.Remove(vEntry.WireKey);
    if vWire.AwaitSnapshot then
      Dec(FAwaiting);
    // ... a channel never sent just leaves the queue
    if vWire.Sent then
      FDropped.Add(vWire);
  end;
end;

procedure TsgcTraderBroker_Coinbase.DoResyncWire(const aWireKey: string);
var
  vWire: TWireEntry;
begin
  // ... unsubscribed meanwhile, or a resync already waits for its snapshot
  if not FWire.TryGetValue(aWireKey, vWire) or vWire.AwaitSnapshot then
    Exit;
  vWire.AwaitSnapshot := True;
  Inc(FAwaiting);
  if vWire.Sent then
  begin
    // ... the next flush drops the channel and takes it again: Coinbase
    // ... answers with a new snapshot
    FDropped.Add(vWire);
    vWire.Sent := False;
  end;
  FWire[aWireKey] := vWire;
end;

procedure TsgcTraderBroker_Coinbase.DoResyncBook(const aSymbol: string);
var
  vEntry: TStreamEntry;
begin
  if FStreams.TryGetValue(CS_SGCTRADER_COINBASE_CH_LEVEL2 + '|' + aSymbol,
    vEntry) then
    DoResyncWire(vEntry.WireKey);
end;

procedure TsgcTraderBroker_Coinbase.DoSnapshotArrived(const aStreamId: string);
var
  vWire: TWireEntry;
  vKey: string;
begin
  if FAwaiting = 0 then
    Exit;
  vKey := CS_SGCTRADER_COINBASE_CH_LEVEL2 + '|' + aStreamId;
  if FWire.TryGetValue(vKey, vWire) and vWire.AwaitSnapshot then
  begin
    vWire.AwaitSnapshot := False;
    Dec(FAwaiting);
    FWire[vKey] := vWire;
  end;
end;

function TsgcTraderBroker_Coinbase.DoIsAwaiting(const aStreamId
  : string): Boolean;
var
  vWire: TWireEntry;
begin
  Result := (FAwaiting > 0) and
    FWire.TryGetValue(CS_SGCTRADER_COINBASE_CH_LEVEL2 + '|' + aStreamId, vWire)
    and vWire.AwaitSnapshot;
end;

procedure TsgcTraderBroker_Coinbase.DoConnectionGap(aExpected, aGot: Int64);
var
  vKeys: TArray<string>;
  vEntry: TStreamEntry;
  vBook: TsgcTraderOrderBook;
  i: Integer;
begin
  vKeys := FStreams.Keys.ToArray;
  TArray.Sort<string>(vKeys);
  for i := 0 to High(vKeys) do
  begin
    if not StartsStr(CS_SGCTRADER_COINBASE_CH_LEVEL2 + '|', vKeys[i]) then
      Continue;
    vEntry := FStreams[vKeys[i]];
    // ... every book of the connection may have lost an update
    vBook := Book(vEntry.Symbol);
    if vBook <> nil then
      vBook.ResetForResync;
    ReportMessage(bekInfo, vEntry.Symbol,
      Format('Book resync: market connection sequence gap, expected %d, got %d',
      [aExpected, aGot]));
    DoResyncWire(vEntry.WireKey);
  end;
end;

procedure TsgcTraderBroker_Coinbase.DoResetSent;
var
  vKeys: TArray<string>;
  vWire: TWireEntry;
  i: Integer;
begin
  FDropped.Clear;
  FHeartbeats := False;
  FAwaiting := 0;
  vKeys := FWire.Keys.ToArray;
  for i := 0 to High(vKeys) do
  begin
    vWire := FWire[vKeys[i]];
    vWire.Sent := False;
    vWire.AwaitSnapshot := False;
    FWire[vKeys[i]] := vWire;
  end;
end;

function TsgcTraderBroker_Coinbase.DoSendFrame(const aFrame: string): Boolean;
begin
  Result := False;
  if FFrames >= CS_SGCTRADER_COINBASE_WS_FRAMES then
    Exit;
  try
    FSink.FClient.WriteData(aFrame);
  except
    on E: Exception do
    begin
      ReportMessage(bekError, '', 'Coinbase subscribe: ' + E.Message);
      Exit;
    end;
  end;
  Inc(FFrames);
  Result := True;
end;

procedure TsgcTraderBroker_Coinbase.DoFlush;
var
  vKeys, vIds, vSend: TArray<string>;
  vWire: TWireEntry;
  vChannel: string;
  vNow: Int64;
  i, c: Integer;
begin
  // ... a channel queued while there is no connection waits for the next up
  if not FUp or (FSink = nil) then
    Exit;
  vNow := Clock.LocalNow;
  if vNow - FFrameWindow >= CS_SGCTRADER_COINBASE_WS_WINDOW_MS then
  begin
    FFrameWindow := vNow;
    FFrames := 0;
  end;
  // ... heartbeats first: the venue closes a connection without a subscribe
  // ... after 5 s, and quiet channels after 60 to 90 s
  if not FHeartbeats then
  begin
    if not DoSendFrame(sgcTraderCoinbaseSubscribeFrame(True,
      CS_SGCTRADER_COINBASE_CH_HEARTBEATS, [])) then
      Exit;
    FHeartbeats := True;
  end;
  // ... the unsubscribes first, one frame per channel: a resync drops a
  // ... channel and takes it again
  while FDropped.Count > 0 do
  begin
    vChannel := FDropped[0].Channel;
    vIds := nil;
    for i := 0 to FDropped.Count - 1 do
      if FDropped[i].Channel = vChannel then
        vIds := vIds + [FDropped[i].StreamId];
    if not DoSendFrame(sgcTraderCoinbaseSubscribeFrame(False, vChannel, vIds))
    then
      Exit;
    for i := FDropped.Count - 1 downto 0 do
      if FDropped[i].Channel = vChannel then
        FDropped.Delete(i);
  end;
  vKeys := FWire.Keys.ToArray;
  TArray.Sort<string>(vKeys);
  for c := 0 to High(CS_COINBASE_CHANNELS) do
  begin
    vIds := nil;
    vSend := nil;
    for i := 0 to High(vKeys) do
    begin
      vWire := FWire[vKeys[i]];
      if (vWire.Channel = CS_COINBASE_CHANNELS[c]) and not vWire.Sent then
      begin
        vIds := vIds + [vWire.StreamId];
        vSend := vSend + [vKeys[i]];
      end;
    end;
    if Length(vIds) = 0 then
      Continue;
    // ... Sent stays False: the next tick tries again
    if not DoSendFrame(sgcTraderCoinbaseSubscribeFrame(True,
      CS_COINBASE_CHANNELS[c], vIds)) then
      Exit;
    for i := 0 to High(vSend) do
    begin
      vWire := FWire[vSend[i]];
      vWire.Sent := True;
      FWire[vSend[i]] := vWire;
    end;
  end;
end;

procedure TsgcTraderBroker_Coinbase.DoTick;
begin
  inherited;
  // ... a stopped sink is freed once its stop has completed
  FRetired.Sweep(Clock.LocalNow);
  DoFlush;
end;

procedure TsgcTraderBroker_Coinbase.DoHandleL2(const aRaw: string;
const aRoute: TsgcTraderCoinbaseRoute);
var
  vFirst: Boolean;
  i: Integer;
begin
  vFirst := True;
  for i := 0 to FMarkets.Count - 1 do
  begin
    if not aRoute.ProductIs(FMarkets.List[i].StreamId) or
      not DoHasStream(CS_SGCTRADER_COINBASE_CH_LEVEL2, FMarkets.List[i].Symbol)
    then
      Continue;
    if not sgcTraderCoinbaseParseL2(aRaw, FMarkets.List[i], FBook) then
    begin
      ReportMessage(bekError, FMarkets.List[i].Symbol,
        'Coinbase l2_data: malformed message ' + Copy(aRaw, 1, 200));
      Exit;
    end;
    if vFirst then
    begin
      vFirst := False;
      if FBook.IsSnapshot then
        DoSnapshotArrived(FMarkets.List[i].StreamId)
      else if DoIsAwaiting(FMarkets.List[i].StreamId) then
        // ... a resync waits for the snapshot of the new subscription
        Exit;
      if FBook.Time > 0 then
        NotifyPublicMessage(FBook.Time);
    end;
    ApplyBookDelta(FMarkets.List[i].Symbol,
      Slice(PsgcTraderCoinbaseLevels(FBook.Bids)^, FBook.BidCount),
      Slice(PsgcTraderCoinbaseLevels(FBook.Asks)^, FBook.AskCount),
      FBook.SeqInfo);
  end;
end;

procedure TsgcTraderBroker_Coinbase.DoHandleMarketData(const aRaw: string);
var
  vRoute: TsgcTraderCoinbaseRoute;
  vTicker: TsgcTraderTicker;
  vSeries: TsgcTraderCandleSeries;
  vLast: TsgcTraderCandle;
  vCount, i, j: Integer;
begin
  if not sgcTraderCoinbaseRoute(aRaw, vRoute) then
  begin
    ReportMessage(bekError, '', 'Coinbase: malformed message ' +
      Copy(aRaw, 1, 200));
    Exit;
  end;
  if vRoute.IsError then
  begin
    ReportMessage(bekError, '', 'Coinbase: ' + Copy(aRaw, 1, 300));
    Exit;
  end;
  // ... one counter per connection over every channel
  if vRoute.HasSeq then
  begin
    if FLastSeq >= 0 then
    begin
      if vRoute.Seq <= FLastSeq then
        Exit;
      if vRoute.Seq > FLastSeq + 1 then
        DoConnectionGap(FLastSeq + 1, vRoute.Seq);
    end;
    FLastSeq := vRoute.Seq;
  end;
  case vRoute.Channel of
    ccL2Data:
      DoHandleL2(aRaw, vRoute);
    ccMarketTrades:
      for i := 0 to FMarkets.Count - 1 do
      begin
        if not DoHasStream(CS_SGCTRADER_COINBASE_CH_MARKET_TRADES,
          FMarkets.List[i].Symbol) then
          Continue;
        if not sgcTraderCoinbaseParseTrades(aRaw, FMarkets.List[i], FTrades,
          vCount) then
        begin
          ReportMessage(bekError, FMarkets.List[i].Symbol,
            'Coinbase market_trades: malformed message ' + Copy(aRaw, 1, 200));
          Exit;
        end;
        for j := 0 to vCount - 1 do
          ApplyTrade(FTrades[j]);
      end;
    ccTicker:
      for i := 0 to FMarkets.Count - 1 do
      begin
        if not DoHasStream(CS_SGCTRADER_COINBASE_CH_TICKER,
          FMarkets.List[i].Symbol) then
          Continue;
        if not TryGetTicker(FMarkets.List[i].Symbol, vTicker) then
          vTicker := Default (TsgcTraderTicker);
        vTicker.Symbol := FMarkets.List[i].Symbol;
        if sgcTraderCoinbaseParseTicker(aRaw, FMarkets.List[i], vTicker) then
          ApplyTicker(vTicker);
      end;
    ccCandles:
      for i := 0 to FMarkets.Count - 1 do
      begin
        if not DoHasStream(CS_SGCTRADER_COINBASE_CH_CANDLES,
          FMarkets.List[i].Symbol) then
          Continue;
        if not sgcTraderCoinbaseParseCandles(aRaw, FMarkets.List[i], FCandles,
          vCount) then
        begin
          ReportMessage(bekError, FMarkets.List[i].Symbol,
            'Coinbase candles: malformed message ' + Copy(aRaw, 1, 200));
          Exit;
        end;
        for j := 0 to vCount - 1 do
        begin
          // ... no closed flag on the wire: a newer bucket closes the last one
          vSeries := Candles(FMarkets.List[i].Symbol, ti5m);
          if (vSeries <> nil) and vSeries.LastCandle(vLast) and
            not vLast.Closed and (vLast.OpenTime < FCandles[j].OpenTime) then
          begin
            vLast.Closed := True;
            ApplyCandle(FMarkets.List[i].Symbol, ti5m, vLast);
          end;
          ApplyCandle(FMarkets.List[i].Symbol, ti5m, FCandles[j]);
        end;
      end;
  end;
end;

procedure TsgcTraderBroker_Coinbase.DoHandleConn(const aRaw: string);
begin
  if aRaw = CS_SGCTRADER_COINBASE_CONN_UP then
  begin
    FUp := True;
    // ... a new connection counts from 0 again
    FLastSeq := -1;
    FHeartbeats := False;
    FFrames := 0;
    sgcTraderLog.Info('Coinbase', 'Coinbase market data: connected');
    NotifyPublicConnected;
    DoFlush;
  end
  else if aRaw = CS_SGCTRADER_COINBASE_CONN_DOWN then
  begin
    FUp := False;
    DoResetSent;
    sgcTraderLog.Info('Coinbase', 'Coinbase market data: disconnected');
    // ... resets the books, the resubscribe of the next up resyncs them
    NotifyPublicDisconnected;
  end
  else if StartsStr(CS_SGCTRADER_COINBASE_CONN_CLOSED, aRaw) then
    sgcTraderLog.Info('Coinbase', 'the venue closed the connection, ' +
      Copy(aRaw, Length(CS_SGCTRADER_COINBASE_CONN_CLOSED) + 1, MaxInt))
  else if StartsStr(CS_SGCTRADER_COINBASE_CONN_ERROR, aRaw) then
    ReportMessage(bekError, '', 'Coinbase market data: ' + Copy(aRaw,
      Length(CS_SGCTRADER_COINBASE_CONN_ERROR) + 1, MaxInt));
end;

procedure TsgcTraderBroker_Coinbase.DoHandleMessage(const aChannel,
  aRaw: string; aRecvMs: Int64);
begin
  if aChannel = CS_SGCTRADER_COINBASE_CH_PUBLIC then
    DoHandleMarketData(aRaw)
  else if aChannel = CS_SGCTRADER_COINBASE_CH_PUBLIC_CONN then
    DoHandleConn(aRaw)
  else if aChannel = CS_SGCTRADER_COINBASE_CH_PRIVATE then
    DoHandlePrivate(aRaw)
  else if aChannel = CS_SGCTRADER_COINBASE_CH_PRIVATE_CONN then
    DoHandlePrivateConn(aRaw);
end;

function TsgcTraderBroker_Coinbase.DoCreateRestClient: TObject;
var
  vClient: TsgcHTTP_API_Coinbase_Rest;
begin
  vClient := TsgcHTTP_API_Coinbase_Rest.Create(nil);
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

procedure TsgcTraderBroker_Coinbase.DoLoadInstruments;
begin
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoCost(CS_SGCTRADER_COINBASE_BUCKET_PUBLIC)], procedure(aClient: TObject)
    var
      vSkipped: TsgcTraderCoinbaseSkipped;
      vInfo: TArray<TsgcTraderCoinbaseProductInfo>;
      vList: TArray<TsgcTraderInstrument>;
      vNative, vAlias: TArray<string>;
      vText: string;
      vUnified, i: Integer;
    begin
      vSkipped := Default (TsgcTraderCoinbaseSkipped);
      vInfo := sgcTraderCoinbaseParseProducts(DoFetchPublic(aClient,
        'GET ' + CS_SGCTRADER_COINBASE_PATH_PRODUCTS + '?product_type=SPOT',
        function(aRest: TsgcHTTP_API_Coinbase_Rest): string
        begin
          Result := aRest.GetPublicProducts('SPOT');
        end), BrokerId, vSkipped);
      SetLength(vList, Length(vInfo));
      SetLength(vNative, Length(vInfo));
      SetLength(vAlias, Length(vInfo));
      vUnified := 0;
      for i := 0 to High(vInfo) do
      begin
        vList[i] := vInfo[i].Instrument;
        vNative[i] := vInfo[i].Instrument.NativeSymbol;
        vAlias[i] := vInfo[i].Alias;
        if vAlias[i] <> '' then
          Inc(vUnified);
      end;
      vText := Format('Coinbase instruments: %d spot (%d on a unified book), ' +
        '%d skipped (%d not spot, %d venue, %d other)', [Length(vInfo),
        vUnified, vSkipped.Total, vSkipped.NotSpot, vSkipped.Venue,
        vSkipped.Other]);
      PostCommand(procedure
        var
          j: Integer;
        begin
          // ... the grids and aliases of the cached markets may have changed
          FMarkets.Clear;
          FAliases.Clear;
          for j := 0 to High(vNative) do
            if vAlias[j] <> '' then
              FAliases.AddOrSetValue(vNative[j], vAlias[j]);
          ApplyInstruments(vList);
          ReportMessage(bekInfo, '', vText);
        end);
    end, DoRestError('Load instruments', '')));
end;

procedure TsgcTraderBroker_Coinbase.DoRequestCandles(const aSymbol: string;
aInterval: TsgcTraderInterval; aEndTime: Int64; aCount: Integer);
var
  vInstrument: TsgcTraderInstrument;
  vGranularity: string;
  vEnd: Int64;
begin
  if aCount <= 0 then
    Exit;
  if not sgcTraderCoinbaseGranularity(aInterval, vGranularity) then
  begin
    ReportMessage(bekInfo, aSymbol, 'Candles: Coinbase has no such interval');
    Exit;
  end;
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) or
    (vInstrument.NativeSymbol = '') then
  begin
    ReportMessage(bekError, aSymbol, 'Candles: unknown instrument');
    Exit;
  end;
  vEnd := aEndTime;
  if vEnd <= 0 then
    vEnd := Clock.LocalNow;
  DoCandlePage(aSymbol, vInstrument.NativeSymbol, aInterval, vGranularity,
    vEnd, aCount);
end;

procedure TsgcTraderBroker_Coinbase.DoCandlePage(const aSymbol,
  aProductId: string; aInterval: TsgcTraderInterval; const aGranularity: string;
aEndTimeMs: Int64; aRemaining: Integer);
var
  vSymbol, vProduct, vGranularity, vKey: string;
  vStart, vEnd, vSec: Int64;
  vLimit: Integer;
begin
  vSymbol := aSymbol;
  vProduct := aProductId;
  vGranularity := aGranularity;
  vLimit := aRemaining;
  if vLimit > CS_SGCTRADER_COINBASE_CANDLES_PAGE then
    vLimit := CS_SGCTRADER_COINBASE_CANDLES_PAGE;
  vSec := sgcTraderIntervalMs(aInterval) div 1000;
  if not sgcTraderCoinbaseCandleWindow(aEndTimeMs, aInterval, vLimit, vStart,
    vEnd) then
    Exit;
  vKey := Format('GET %s/%s/candles?start=%d&end=%d&granularity=%s',
    [CS_SGCTRADER_COINBASE_PATH_PRODUCTS, vProduct, vStart, vEnd,
    vGranularity]);
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoCost(CS_SGCTRADER_COINBASE_BUCKET_PUBLIC)], procedure(aClient: TObject)
    var
      vCandles: TArray<TsgcTraderCandle>;
    begin
      vCandles := sgcTraderCoinbaseParseRestCandles(DoFetchPublic(aClient, vKey,
        function(aRest: TsgcHTTP_API_Coinbase_Rest): string
        begin
          Result := aRest.GetPublicProductCandles(vProduct, IntToStr(vStart),
            IntToStr(vEnd), vGranularity);
        end), aInterval, Clock.LocalNow);
      if Length(vCandles) > 0 then
        PostCommand(procedure
          begin
            ApplyCandleHistory(vSymbol, aInterval, vCandles);
          end);
      // ... buckets without trades are left out: page on by the window, not
      // ... by the count, and stop at the first empty window
      if (aRemaining > vLimit) and (Length(vCandles) > 0) then
        DoCandlePage(vSymbol, vProduct, aInterval, vGranularity,
          (vStart - vSec) * 1000, aRemaining - vLimit);
    end, DoRestError('Candles', aSymbol)));
end;

{ --- private half --- }

type
  { the protected request methods sign with the options of the component }
  TsgcTraderCoinbaseRest = class(TsgcHTTP_API_Coinbase_Rest);

procedure sgcTraderCoinbaseOrderToRest(const aOrder: TsgcTraderOrder;
const aProductId: string; aRest: TsgcHTTPCoinbaseOrder);
begin
  if aOrder.ReduceOnly then
    raise EsgcTraderBroker.Create('Coinbase spot has no reduce only orders');
  if aOrder.Qty.Sign <= 0 then
    raise EsgcTraderBroker.Create('Coinbase: the quantity must be positive');
  aRest.Client_oid := aOrder.ClientOrderId;
  aRest.Product_id := aProductId;
  if aOrder.Side = tsBuy then
    aRest.Side := coisBuy
  else
    aRest.Side := coisSell;
  aRest.BaseSizeText := aOrder.Qty.ToString;
  aRest.Post_only := False;
  case aOrder.OrderType of
    totMarket:
      aRest._Type := coioMarket;
    totLimit:
      begin
        aRest.PriceText := aOrder.Price.ToString;
        case aOrder.TimeInForce of
          ttfIOC:
            aRest._Type := coioLimit_ioc;
          ttfFOK:
            aRest._Type := coioLimit_fok;
          ttfPostOnly:
            begin
              aRest._Type := coioLimit_gtc;
              aRest.Post_only := True;
            end;
        else
          aRest._Type := coioLimit_gtc;
        end;
      end;
    totStopLimit:
      begin
        if aOrder.TimeInForce <> ttfGTC then
          raise EsgcTraderBroker.Create
            ('Coinbase stop limit orders are GTC only');
        aRest._Type := coioStopLimit_gtc;
        aRest.PriceText := aOrder.Price.ToString;
        aRest.StopPriceText := aOrder.StopPrice.ToString;
        // ... a buy stop triggers when the price rises to the stop, a sell
        // ... stop when it falls to it
        if aOrder.Side = tsBuy then
          aRest.Stop_Direction := coosdUp
        else
          aRest.Stop_Direction := coosdDown;
      end;
  else
    raise EsgcTraderBroker.Create('Coinbase spot has no ' +
      sgcTraderEnumToStr(aOrder.OrderType) + ' orders');
  end;
end;

function TsgcTraderBroker_Coinbase.SupportedOrderKinds: TsgcTraderOrderKinds;
begin
  Result := [tokMarket, tokLimit, tokLimitMaker, tokStopLimit];
end;

procedure TsgcTraderBroker_Coinbase.SetCredentials(const aApiKey,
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

procedure TsgcTraderBroker_Coinbase.DoCredentials(aRest: TObject);
begin
  FCredLock.Enter;
  try
    if aRest is TsgcHTTP_API_Coinbase_Rest then
    begin
      TsgcHTTP_API_Coinbase_Rest(aRest).CoinbaseOptions.ApiKey := FApiKey;
      TsgcHTTP_API_Coinbase_Rest(aRest).CoinbaseOptions.ApiSecret := FApiSecret;
    end
    else if aRest is TsgcWS_API_Coinbase then
    begin
      TsgcWS_API_Coinbase(aRest).Coinbase.ApiKey := FApiKey;
      TsgcWS_API_Coinbase(aRest).Coinbase.ApiSecret := FApiSecret;
    end;
  finally
    FCredLock.Leave;
  end;
end;

function TsgcTraderBroker_Coinbase.DoFetchPrivate(aClient: TObject;
const aKey: string; const aFetch: TFunc<TsgcHTTP_API_Coinbase_Rest,
  string>): string;
var
  vFetch: TFunc<TsgcHTTP_API_Coinbase_Rest, string>;
begin
  vFetch := aFetch;
  Result := FetchRest(aClient, aKey, function(aRestClient: TObject): string
    begin
      DoCredentials(aRestClient);
      try
        Result := vFetch(TsgcHTTP_API_Coinbase_Rest(aRestClient));
      except
        on E: EsgcHTTPAPIProtocolException do
          raise EsgcTraderBrokerHttp.Create(E.ErrorCode, E.RetryAfterMs,
            E.ErrorMessage);
      end;
    end);
end;

function TsgcTraderBroker_Coinbase.DoIsDefinite(E: Exception): Boolean;
begin
  // ... an HTTP answer refused the request; a timeout, a socket error or a
  // ... server error leaves its outcome unknown
  Result := (E is EsgcTraderBrokerHttp) and
    (EsgcTraderBrokerHttp(E).Status >= 400) and
    (EsgcTraderBrokerHttp(E).Status < 500);
end;

function TsgcTraderBroker_Coinbase.DoIsKeyError(E: Exception): Boolean;
begin
  // ... the library refuses a secret that is not an EC PEM key before it
  // ... signs; its text names the problem, never the secret
  Result := not(E is EsgcTraderBrokerHttp) and (Pos('ECDSA', E.Message) > 0);
end;

procedure TsgcTraderBroker_Coinbase.DoPenalize(E: Exception);
begin
  if E is EsgcTraderBrokerHttp then
    PenalizeHttp(EsgcTraderBrokerHttp(E).Status, EsgcTraderBrokerHttp(E)
      .RetryAfterMs);
end;

procedure TsgcTraderBroker_Coinbase.DoOrderError(const aClientOrderId,
  aSymbol: string; E: Exception);
var
  vId, vReason: string;
begin
  DoPenalize(E);
  vId := aClientOrderId;
  vReason := DoErrorText(E);
  if not DoIsDefinite(E) and not DoIsKeyError(E) then
  begin
    // ... never resent: the order timeout queries it by client_order_id
    ReportMessage(bekInfo, aSymbol, 'Order ' + vId + ': send status unknown (' +
      vReason + '), it is queried after the order timeout');
    Exit;
  end;
  PostCommand(procedure
    begin
      ApplyOrderReject(vId, vReason);
    end);
end;

procedure TsgcTraderBroker_Coinbase.DoRetirePrivate;
var
  vSink: TSink;
begin
  vSink := FPrivSink;
  if vSink = nil then
    Exit;
  FPrivSink := nil;
  TInterlocked.Increment(FPrivGen);
  vSink.FClient.WatchDog.Enabled := False;
  vSink.DoStop;
  FRetired.Add(vSink, vSink.DoStopped);
end;

procedure TsgcTraderBroker_Coinbase.DoSubscribePrivate;
var
  vWS: TsgcWS_API_Coinbase;
begin
  // ... a replay (Offline) has no connection: its records carry the answers
  if (FPrivSink = nil) or not FPrivUp then
    Exit;
  vWS := FPrivSink.FWS;
  DoCredentials(vWS);
  try
    vWS.SubscribeHeartBeat;
    // ... every product; the library signs a fresh JWT for this frame
    vWS.SubscribeUser('');
  except
    on E: Exception do
    begin
      NotifyAuthFailed('Coinbase user channel: ' + E.Message);
      DoRetirePrivate;
    end;
  end;
end;

procedure TsgcTraderBroker_Coinbase.DoHandlePrivateConn(const aRaw: string);
begin
  if aRaw = CS_SGCTRADER_COINBASE_CONN_UP then
  begin
    if FPrivUp then
      Exit;
    FPrivUp := True;
    FPrivReady := False;
    sgcTraderLog.Info('Coinbase', 'Coinbase user endpoint: connected, ' +
      'subscribing the user channel');
    NotifyPrivateConnected;
    DoSubscribePrivate;
  end
  else if aRaw = CS_SGCTRADER_COINBASE_CONN_DOWN then
  begin
    if FPrivUp then
    begin
      FPrivUp := False;
      NotifyPrivateDisconnected;
    end;
    FPrivReady := False;
    ReportMessage(bekInfo, '', 'Coinbase user endpoint: disconnected');
  end
  else if StartsStr(CS_SGCTRADER_COINBASE_CONN_CLOSED, aRaw) then
    sgcTraderLog.Info('Coinbase', 'the venue closed the user connection, ' +
      Copy(aRaw, Length(CS_SGCTRADER_COINBASE_CONN_CLOSED) + 1, MaxInt))
  else if StartsStr(CS_SGCTRADER_COINBASE_CONN_ERROR, aRaw) then
    ReportMessage(bekError, '', 'Coinbase user endpoint: ' + Copy(aRaw,
      Length(CS_SGCTRADER_COINBASE_CONN_ERROR) + 1, MaxInt));
end;

procedure TsgcTraderBroker_Coinbase.DoHandlePrivate(const aRaw: string);
var
  vError: TsgcTraderCoinbaseError;
  vOrders: TArray<TsgcTraderCoinbaseOrderUpdate>;
  vSnapshot: Boolean;
  vUnknown, i: Integer;
begin
  if sgcTraderCoinbaseParseError(aRaw, vError) then
  begin
    if not FPrivReady then
    begin
      NotifyAuthFailed('Coinbase user channel refused: ' + vError.Message);
      DoRetirePrivate;
    end
    else
      ReportMessage(bekError, '', 'Coinbase user channel: ' + vError.Message);
    Exit;
  end;
  if Pos('"channel":"subscriptions"', aRaw) > 0 then
  begin
    if not FPrivReady and sgcTraderCoinbaseSubscribed(aRaw,
      CS_SGCTRADER_COINBASE_CH_USER) then
    begin
      FPrivReady := True;
      NotifyAuthenticated;
      NotifyPrivateReady;
    end;
    Exit;
  end;
  if Pos('"channel":"user"', aRaw) = 0 then
    Exit;
  try
    if not sgcTraderCoinbaseParseUser(aRaw, vOrders, vSnapshot) then
      raise EsgcTraderCoinbase.Create('no events');
  except
    on E: Exception do
    begin
      ReportMessage(bekError, '', 'Coinbase user: malformed message (' +
        E.Message + ') ' + Copy(aRaw, 1, 200));
      Exit;
    end;
  end;
  vUnknown := 0;
  for i := 0 to High(vOrders) do
    if vOrders[i].Known then
      DoApplyUserOrder(vOrders[i])
    else
      Inc(vUnknown);
  if vUnknown > 0 then
    sgcTraderLog.Info('Coinbase', IntToStr(vUnknown) +
      ' user channel orders of a type sgcTrader does not handle left out');
end;

procedure TsgcTraderBroker_Coinbase.DoApplyUserOrder(const aUpdate
  : TsgcTraderCoinbaseOrderUpdate);
begin
  // ... the user channel has no fill event: a cumulative quantity larger
  // ... than the fills applied fetches the fills of the order (price, size,
  // ... commission)
  ApplyOrderUpdate(aUpdate.Order);
  DoCheckFills(aUpdate.Order);
end;

procedure TsgcTraderBroker_Coinbase.DoCheckFills(const aOrder: TsgcTraderOrder);
var
  vSum: TsgcTraderDecimal;
begin
  // ... the filled quantity of the order (user channel, reconcile or query)
  // ... is larger than the sum of the fills already applied: fills made while
  // ... the user channel was down are fetched, a repeated trade id is dropped
  if (aOrder.ExchangeOrderId = '') or (aOrder.FilledQty.Sign <= 0) then
    Exit;
  if not FFillQty.TryGetValue(aOrder.ExchangeOrderId, vSum) then
    vSum := TsgcTraderDecimal.Zero;
  if aOrder.FilledQty > vSum then
    DoFetchFills(aOrder.ExchangeOrderId, aOrder.ClientOrderId, aOrder.Symbol);
end;

procedure TsgcTraderBroker_Coinbase.DoFetchFills(const aOrderId, aClientOrderId,
  aSymbol: string);
var
  vId, vCid, vSymbol, vKey: string;
begin
  vId := aOrderId;
  vCid := aClientOrderId;
  vSymbol := aSymbol;
  vKey := 'GET /orders/historical/fills?order_ids=' + vId;
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoCost(CS_SGCTRADER_COINBASE_BUCKET_PRIVATE)], procedure(aClient: TObject)
    var
      vFills, vAll: TArray<TsgcTraderFill>;
      vPage: TsgcTraderCoinbasePage;
      vCursor, vPath: string;
      vPages: Integer;
    begin
      // ... every page of the fills of the order (cursor paging)
      vAll := nil;
      vCursor := '';
      vPages := 0;
      repeat
        if vCursor = '' then
        begin
          if not sgcTraderCoinbaseParseFills(DoFetchPrivate(aClient, vKey,
            function(aRest: TsgcHTTP_API_Coinbase_Rest): string
            begin
              Result := aRest.GetFillsByOrderId(vId);
            end), vFills, vPage) then
            raise EsgcTraderBroker.Create('malformed fills');
        end
        else
        begin
          vPath := '/orders/historical/fills?order_ids=' + vId + '&cursor='
            + vCursor;
          if not sgcTraderCoinbaseParseFills(DoFetchPrivate(aClient,
            'GET ' + vPath, function(aRest: TsgcHTTP_API_Coinbase_Rest): string
            begin
              Result := TsgcTraderCoinbaseRest(aRest).DoHTTP_GET_PRIVATE(vPath);
            end), vFills, vPage) then
            raise EsgcTraderBroker.Create('malformed fills');
        end;
        vAll := vAll + vFills;
        vCursor := vPage.Cursor;
        Inc(vPages);
      until not vPage.HasNext or (vCursor = '') or
        (vPages >= CS_SGCTRADER_COINBASE_MAX_PAGES);
      if vPage.HasNext then
        raise EsgcTraderBroker.Create('too many fill pages');
      PostCommand(procedure
        var
          vSum: TsgcTraderDecimal;
          j: Integer;
        begin
          for j := 0 to High(vAll) do
          begin
            if FFillIds.ContainsKey(vAll[j].TradeId) then
              Continue;
            FFillIds.Add(vAll[j].TradeId, True);
            if FFillQty.TryGetValue(vId, vSum) then
              FFillQty.AddOrSetValue(vId, vSum + vAll[j].Qty)
            else
              FFillQty.Add(vId, vAll[j].Qty);
            vAll[j].ClientOrderId := vCid;
            ApplyFill(vAll[j]);
          end;
        end);
    end, DoRestError('Fills', aSymbol)));
end;

procedure TsgcTraderBroker_Coinbase.DoApplyFees;
var
  vList: TArray<TsgcTraderInstrument>;
  i: Integer;
begin
  if not FHasFees then
    Exit;
  vList := Instruments.List(BrokerId);
  if Length(vList) = 0 then
    Exit;
  for i := 0 to High(vList) do
    sgcTraderSetFees(vList[i], FMakerFee, FTakerFee, False);
  ApplyInstruments(vList);
end;

procedure TsgcTraderBroker_Coinbase.DoReconcile(aGeneration: Integer);
begin
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoCost(CS_SGCTRADER_COINBASE_BUCKET_PRIVATE, 3)],
    procedure(aClient: TObject)
    var
      vPageOrders: TArray<TsgcTraderCoinbaseOrderUpdate>;
      vPageBalances, vBalances: TArray<TsgcTraderBalance>;
      vOrders: TArray<TsgcTraderOrder>;
      vPage: TsgcTraderCoinbasePage;
      vCursor, vPath, vFees: string;
      vMaker, vTaker: TsgcTraderDecimal;
      vHasFees: Boolean;
      vUnknown, vPages, i: Integer;
      vKnown: TsgcTraderOrder;
    begin
      // ... every page of the open orders: an order on a page not read
      // ... would be treated as gone
      vOrders := nil;
      vUnknown := 0;
      vCursor := '';
      vPages := 0;
      repeat
        vPath := '/orders/historical/batch?order_status=OPEN&limit=' +
          IntToStr(CS_SGCTRADER_COINBASE_LIST_LIMIT);
        if vCursor <> '' then
          vPath := vPath + '&cursor=' + vCursor;
        if not sgcTraderCoinbaseParseRestOrders(DoFetchPrivate(aClient,
          'GET ' + vPath, function(aRest: TsgcHTTP_API_Coinbase_Rest): string
          begin
            Result := TsgcTraderCoinbaseRest(aRest).DoHTTP_GET_PRIVATE(vPath);
          end), vPageOrders, vPage) then
          raise EsgcTraderBroker.Create('malformed open orders');
        for i := 0 to High(vPageOrders) do
          if vPageOrders[i].Known then
          begin
            // ... a known order takes no exchange time: last_fill_time is
            // ... not the time base of the user channel timestamp, the fills
            // ... guard staleness (an order placed elsewhere keeps it)
            if Orders.TryGetByClientId(vPageOrders[i].Order.ClientOrderId,
              vKnown) then
              vPageOrders[i].Order.UpdateTime := 0;
            vOrders := vOrders + [vPageOrders[i].Order];
          end
          else
            Inc(vUnknown);
        vCursor := vPage.Cursor;
        Inc(vPages);
      until not vPage.HasNext or (vCursor = '') or
        (vPages >= CS_SGCTRADER_COINBASE_MAX_PAGES);
      if vPage.HasNext then
        raise EsgcTraderBroker.Create('too many open order pages');
      vBalances := nil;
      vCursor := '';
      vPages := 0;
      repeat
        vPath := '/accounts?limit=' +
          IntToStr(CS_SGCTRADER_COINBASE_LIST_LIMIT);
        if vCursor <> '' then
          vPath := vPath + '&cursor=' + vCursor;
        if not sgcTraderCoinbaseParseAccounts(DoFetchPrivate(aClient,
          'GET ' + vPath, function(aRest: TsgcHTTP_API_Coinbase_Rest): string
          begin
            Result := TsgcTraderCoinbaseRest(aRest).DoHTTP_GET_PRIVATE(vPath);
          end), vPageBalances, vPage) then
          raise EsgcTraderBroker.Create('malformed accounts');
        vBalances := vBalances + vPageBalances;
        vCursor := vPage.Cursor;
        Inc(vPages);
      until not vPage.HasNext or (vCursor = '') or
        (vPages >= CS_SGCTRADER_COINBASE_MAX_PAGES);
      // ... the fee tier replaces the default rates; a failure keeps them
      vHasFees := False;
      vFees := '';
      try
        vHasFees := sgcTraderCoinbaseParseFeeTier(DoFetchPrivate(aClient,
          'GET /transaction_summary?product_type=SPOT',
          function(aRest: TsgcHTTP_API_Coinbase_Rest): string
          begin
            Result := aRest.GetTransactionSummary('SPOT');
          end), vMaker, vTaker);
      except
        on E: Exception do
          vFees := DoErrorText(E);
      end;
      if vUnknown > 0 then
        ReportMessage(bekInfo, '', 'Reconcile: ' + IntToStr(vUnknown) +
          ' open orders of a type sgcTrader does not handle are left out');
      PostCommand(procedure
        var
          j: Integer;
        begin
          if vHasFees then
          begin
            FMakerFee := vMaker;
            FTakerFee := vTaker;
            FHasFees := True;
            DoApplyFees;
            ReportMessage(bekInfo, '', 'Coinbase fee tier: maker ' +
              vMaker.ToString + ', taker ' + vTaker.ToString);
          end
          else
            ReportMessage(bekInfo, '', 'Coinbase fee tier not read, the ' +
              'default rates stay (' + vFees + ')');
          CompleteReconcile(aGeneration, True, vOrders, [], vBalances);
          // ... an open order filled further while the user channel was down
          for j := 0 to High(vOrders) do
            DoCheckFills(vOrders[j]);
        end);
    end, procedure(E: Exception)
    var
      vReason: string;
      vKey: Boolean;
    begin
      DoPenalize(E);
      vKey := DoIsKeyError(E);
      vReason := 'Reconcile: ' + DoErrorText(E);
      PostCommand(procedure
        begin
          if vKey then
            NotifyAuthFailed(vReason);
          CompleteReconcile(aGeneration, False, [], [], [], vReason);
        end);
    end));
end;

procedure TsgcTraderBroker_Coinbase.DoSendOrder(const aOrder: TsgcTraderOrder);
var
  vInstrument: TsgcTraderInstrument;
  vRest: TsgcHTTPCoinbaseOrder;
  vId, vSymbol, vProduct, vKey: string;
  vOrder: TsgcTraderOrder;
begin
  if not Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aOrder.Symbol);
  // ... raises for an order Coinbase cannot take: the base rejects it
  vRest := TsgcHTTPCoinbaseOrder.Create;
  try
    sgcTraderCoinbaseOrderToRest(aOrder, vInstrument.NativeSymbol, vRest);
  finally
    vRest.Free;
  end;
  vOrder := aOrder;
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  vProduct := vInstrument.NativeSymbol;
  vKey := 'POST /orders?client_order_id=' + vId;
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoCost(CS_SGCTRADER_COINBASE_BUCKET_PRIVATE)], procedure(aClient: TObject)
    var
      vOrderId: string;
      vError: TsgcTraderCoinbaseError;
      vReason: string;
    begin
      if sgcTraderCoinbaseParseCreateAck(DoFetchPrivate(aClient, vKey,
        function(aRest: TsgcHTTP_API_Coinbase_Rest): string
        var
          oOrder: TsgcHTTPCoinbaseOrder;
        begin
          oOrder := TsgcHTTPCoinbaseOrder.Create;
          try
            sgcTraderCoinbaseOrderToRest(vOrder, vProduct, oOrder);
            Result := aRest.PlaceNewOrder(oOrder);
          finally
            oOrder.Free;
          end;
        end), vOrderId, vError) then
        PostCommand(procedure
          begin
            ApplyOrderAck(vId, vOrderId, Clock.LocalNow);
          end)
      else
      begin
        // ... error_response of the order: a definite refusal
        vReason := 'Coinbase ' + vError.Error + ' ' + vError.Message;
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

procedure TsgcTraderBroker_Coinbase.DoSendAmend(const aOrder: TsgcTraderOrder;
const aNewPrice, aNewQty: TsgcTraderDecimal);
var
  vId, vSymbol, vOrderId, vPrice, vSize, vStop, vKey: string;
begin
  if aOrder.ExchangeOrderId = '' then
    raise EsgcTraderBroker.Create('Amend: the order is not acknowledged yet');
  if not(aOrder.OrderType in [totLimit, totStopLimit]) then
    raise EsgcTraderBroker.Create('Coinbase amends limit and stop limit ' +
      'orders only');
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  vOrderId := aOrder.ExchangeOrderId;
  vPrice := aNewPrice.ToString;
  vSize := aNewQty.ToString;
  vStop := '';
  if aOrder.OrderType = totStopLimit then
    vStop := aOrder.StopPrice.ToString;
  vKey := 'POST /orders/edit?order_id=' + vOrderId;
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoCost(CS_SGCTRADER_COINBASE_BUCKET_PRIVATE)], procedure(aClient: TObject)
    var
      vReason: string;
    begin
      // ... accepted: the user channel reports the amended order
      if not sgcTraderCoinbaseParseEditAck(DoFetchPrivate(aClient, vKey,
        function(aRest: TsgcHTTP_API_Coinbase_Rest): string
        begin
          Result := aRest.EditOrder(vOrderId, vPrice, vSize, vStop);
        end), vReason) then
        ReportMessage(bekError, vSymbol, 'Amend ' + vId + ': Coinbase '
          + vReason);
    end, procedure(E: Exception)
    var
      vReason: string;
    begin
      DoPenalize(E);
      vReason := DoErrorText(E);
      if not DoIsDefinite(E) and not DoIsKeyError(E) then
        ReportMessage(bekInfo, vSymbol, 'Amend ' + vId + ': status unknown (' +
          vReason + '), the user channel or the next query reports it')
      else
        ReportMessage(bekError, vSymbol, 'Amend ' + vId + ': ' + vReason);
    end));
end;

procedure TsgcTraderBroker_Coinbase.DoSendCancel(const aOrder: TsgcTraderOrder);
begin
  DoCancelIds([aOrder]);
end;

function TsgcTraderBroker_Coinbase.DoSendCancelAll(const aSymbol: string;
const aOrders: TArray<TsgcTraderOrder>): Boolean;
var
  vChunk: TArray<TsgcTraderOrder>;
  i, n: Integer;
begin
  // ... no cancel all endpoint: batch_cancel of the reconciled open orders
  i := 0;
  while i < Length(aOrders) do
  begin
    n := Length(aOrders) - i;
    if n > CS_SGCTRADER_COINBASE_CANCEL_BATCH_MAX then
      n := CS_SGCTRADER_COINBASE_CANCEL_BATCH_MAX;
    vChunk := Copy(aOrders, i, n);
    DoCancelIds(vChunk);
    Inc(i, n);
  end;
  Result := True;
end;

procedure TsgcTraderBroker_Coinbase.DoCancelIds(const aOrders
  : TArray<TsgcTraderOrder>);
var
  vIds, vCids: TArray<string>;
  vKey: string;
  i: Integer;
begin
  vIds := nil;
  vCids := nil;
  for i := 0 to High(aOrders) do
    if aOrders[i].ExchangeOrderId = '' then
      // ... never acknowledged: the order timeout queries it
      ApplyCancelReject(aOrders[i].ClientOrderId,
        'Cancel: the order is not acknowledged yet')
    else
    begin
      vIds := vIds + [aOrders[i].ExchangeOrderId];
      vCids := vCids + [aOrders[i].ClientOrderId];
    end;
  if Length(vIds) = 0 then
    Exit;
  vKey := 'POST /orders/batch_cancel?order_ids=' + string.Join(',', vIds);
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoCost(CS_SGCTRADER_COINBASE_BUCKET_PRIVATE)], procedure(aClient: TObject)
    var
      vItems: TArray<TsgcTraderCoinbaseCancelItem>;
    begin
      if not sgcTraderCoinbaseParseCancel(DoFetchPrivate(aClient, vKey,
        function(aRest: TsgcHTTP_API_Coinbase_Rest): string
        begin
          Result := aRest.CancelOrders(vIds);
        end), vItems) then
        raise EsgcTraderBroker.Create('malformed cancel answer');
      PostCommand(procedure
        var
          j, k: Integer;
          vCid, vReason: string;
        begin
          // ... the accepted ones wait for the user channel or the order
          // ... timeout, their final status is never guessed
          for j := 0 to High(vItems) do
          begin
            if vItems[j].Success then
              Continue;
            vCid := '';
            for k := 0 to High(vIds) do
              if vIds[k] = vItems[j].OrderId then
                vCid := vCids[k];
            if vCid = '' then
              Continue;
            vReason := 'Coinbase ' + vItems[j].FailureReason;
            if sgcTraderCoinbaseCancelIsFinal(vItems[j].FailureReason) then
              DoCancelUnknown(vCid, vReason)
            else
              ApplyCancelReject(vCid, vReason);
          end;
        end);
    end, procedure(E: Exception)
    var
      vReason: string;
    begin
      DoPenalize(E);
      vReason := DoErrorText(E);
      if not DoIsDefinite(E) and not DoIsKeyError(E) then
      begin
        ReportMessage(bekInfo, '', 'Cancel: status unknown (' + vReason +
          '), the orders are queried after the order timeout');
        Exit;
      end;
      PostCommand(procedure
        var
          j: Integer;
        begin
          for j := 0 to High(vCids) do
            ApplyCancelReject(vCids[j], vReason);
        end);
    end));
end;

procedure TsgcTraderBroker_Coinbase.DoQueryOrder(const aOrder: TsgcTraderOrder);
begin
  DoQueryByClientId(aOrder, False);
end;

procedure TsgcTraderBroker_Coinbase.DoCancelUnknown(const aClientOrderId,
  aReason: string);
var
  vOrder: TsgcTraderOrder;
  vText: string;
begin
  // the order is not open at Coinbase any more: filled, canceled or a cancel
  // already placed. It is reconciled by client_order_id, never resent.
  if not Orders.TryGetByClientId(aClientOrderId, vOrder) then
    Exit;
  vText := 'Cancel ' + aClientOrderId + ' rejected: ' + aReason;
  sgcTraderLog.Warn('Coinbase', vText);
  ReportMessage(bekInfo, vOrder.Symbol, vText);
  // back to the open status without a message, the query sets the final one
  ApplyCancelReject(aClientOrderId, '');
  DoQueryByClientId(vOrder, True);
end;

procedure TsgcTraderBroker_Coinbase.DoCancelNotFound(const aClientOrderId,
  aSymbol: string);
var
  vOrder: TsgcTraderOrder;
begin
  if not Orders.TryGetByClientId(aClientOrderId, vOrder) or
    (vOrder.Status in [tosFilled, tosCanceled, tosRejected, tosExpired]) then
    Exit;
  vOrder.Status := tosCanceled;
  ApplyOrderUpdate(vOrder);
  ReportMessage(bekInfo, aSymbol, 'cancel: ' + aClientOrderId +
    ' already final (not found)');
end;

procedure TsgcTraderBroker_Coinbase.DoQueryByClientId
  (const aOrder: TsgcTraderOrder; aAfterCancel: Boolean);
var
  vAfter: Boolean;
  vInstrument: TsgcTraderInstrument;
  vId, vSymbol, vPath: string;
begin
  vAfter := aAfterCancel;
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  if not Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) then
  begin
    ApplyQueryFailed(vId, 'Unknown instrument ' + vSymbol);
    Exit;
  end;
  // ... list orders has no client_order_id filter: the order by its id when
  // ... known, else the newest orders of its product, matched by
  // ... client_order_id (a timed out order is among them)
  if aOrder.ExchangeOrderId <> '' then
    vPath := '/orders/historical/' + aOrder.ExchangeOrderId
  else
    vPath := '/orders/historical/batch?product_ids=' + vInstrument.NativeSymbol
      + '&limit=' + IntToStr(CS_SGCTRADER_COINBASE_LIST_LIMIT);
  EnqueueRest(TsgcTraderRestJob.Create
    ([DoCost(CS_SGCTRADER_COINBASE_BUCKET_PRIVATE)], procedure(aClient: TObject)
    var
      vOrders: TArray<TsgcTraderCoinbaseOrderUpdate>;
      vPage: TsgcTraderCoinbasePage;
      vFound: TsgcTraderOrder;
      vHas: Boolean;
      i: Integer;
    begin
      if not sgcTraderCoinbaseParseRestOrders(DoFetchPrivate(aClient,
        'GET ' + vPath, function(aRest: TsgcHTTP_API_Coinbase_Rest): string
        begin
          Result := TsgcTraderCoinbaseRest(aRest).DoHTTP_GET_PRIVATE(vPath);
        end), vOrders, vPage) then
        raise EsgcTraderBroker.Create('malformed answer');
      vHas := False;
      for i := 0 to High(vOrders) do
        if vOrders[i].Order.ClientOrderId = vId then
        begin
          vFound := vOrders[i].Order;
          // ... a REST snapshot is current: its last_fill_time is older than
          // ... the user channel timestamp of that fill, never use it as the
          // ... exchange time or the FILLED or CANCELLED answer is dropped
          vFound.UpdateTime := 0;
          vHas := True;
          Break;
        end;
      PostCommand(procedure
        begin
          if not vHas then
          begin
            if vAfter then
              DoCancelNotFound(vId, vSymbol)
            else
              ApplyOrderNotFound(vId, 'Not found at Coinbase');
            Exit;
          end;
          ApplyOrderUpdate(vFound);
          // ... fills made while the user channel was down or the order
          // ... timed out (a FILLED answer brings its missing fills)
          DoCheckFills(vFound);
          if vAfter and (vFound.Status in [tosFilled, tosCanceled, tosRejected,
            tosExpired]) then
            ReportMessage(bekInfo, vSymbol, 'cancel: ' + vId +
              ' already final (' + sgcTraderEnumToStr(vFound.Status) + ')');
        end);
    end, procedure(E: Exception)
    var
      vReason: string;
      vGone: Boolean;
    begin
      DoPenalize(E);
      vReason := DoErrorText(E);
      vGone := (E is EsgcTraderBrokerHttp) and (EsgcTraderBrokerHttp(E)
        .Status = 404);
      PostCommand(procedure
        begin
          if vGone then
          begin
            if vAfter then
              DoCancelNotFound(vId, vSymbol)
            else
              ApplyOrderNotFound(vId, 'Not found at Coinbase: ' + vReason);
          end
          else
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

function TsgcTraderBroker_Coinbase.DoDropPublic: Boolean;
begin
  Result := True;
  // ... a replay has no socket: the down item its OnDisconnect pushes
  if Offline then
  begin
    DoSocketPush(CS_SGCTRADER_COINBASE_CH_PUBLIC_CONN,
      CS_SGCTRADER_COINBASE_CONN_DOWN);
    Exit;
  end;
  // ... the socket closes under the client and its WatchDog reconnects;
  // ... a connection already down is reconnecting
  if (FSink <> nil) and (FSink.FClient <> nil) then
    DoDropConnection(FSink.FClient);
end;

end.
