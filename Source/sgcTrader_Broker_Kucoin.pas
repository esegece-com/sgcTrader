{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Broker_Kucoin;

{$I sgcVer.inc}
{ KuCoin Classic API adapter (TsgcTraderBroker_Kucoin, id "kucoin"): one
  adapter for the spot market (api.kucoin.com) and the USDT linear
  perpetuals (api-futures.kucoin.com) of a Classic account. KuCoin has no
  sandbox and no demo trading (the sandbox was delisted on 2023-07-10).

  Phase 8 public half, which needs no keys:
  - REST (one TsgcHTTP_API_Kucoin_Rest and one TsgcHTTP_API_Kucoin_Futures_Rest
  per REST worker): instruments (GET /api/v2/symbols and GET
  /api/v1/contracts/active, one answer each), candle history (spot GET
  /api/v1/market/candles, at most 1500 rows, startAt and endAt in seconds;
  futures GET /api/v1/kline/query, at most 500 rows, from and to in ms; the
  next page ends before the oldest candle), book snapshots (spot GET
  /api/v1/market/orderbook/level2_100, public, top 100 per side; futures GET
  /api/v1/level2/snapshot, full depth).
  - WebSocket: one TsgcWS_API_Kucoin (spot) and one TsgcWS_API_Kucoin_Futures
  with their clients. The component asks for the bullet token on connect
  (POST /api/v1/bullet-public of its host), connects to the endpoint of the
  answer and sends the JSON ping every pingInterval (HeartBeat of the
  client). The adapter subscribes after the welcome message, one topic per
  frame, paced by a TsgcTraderStreamPacer per connection, with its own
  frames (Resubscribe False). Topics: /market/level2, /market/match,
  /market/ticker and /market/candles (spot); /contractMarket/level2,
  /contractMarket/execution, /contractMarket/ticker (ticker V1: the last
  match price with the best bid and ask, sent with SubscribeSymbolTicker of
  the futures component) plus /contract/instrument (mark price and funding)
  and
  /contractMarket/limitCandle (futures).
  - Books: sequence policy bspBinanceSpot. The REST snapshot is fetched
  after the subscribe frame of the book. Spot messages are held by the
  adapter while the book is not synced and are applied after the snapshot,
  each one with the rows whose own sequence is not above the last id of the
  book dropped by the parse step (FirstId sequenceStart, LastId
  sequenceEnd). Futures messages go to the book at once with FirstId =
  LastId = sequence. A gap is a resync (a new REST snapshot).
  - Session: the public session is live while both public connections are
  up, as in the Bybit adapter.
  - Doc pages (www.kucoin.com/docs-new, read 2026-11-26):
  websocket-api/base-info/introduction (welcome, ping, subscribe, 24 h
  token), get-public-token-spot-margin, 3470068w0 (spot level2 sequence
  rules), 3470082w0 (futures level2), rest/spot-trading/market-data
  (get-all-symbols, get-klines, get-full-orderbook),
  rest/futures-trading/market-data (get-symbol, get-klines,
  get-full-orderbook).

  Private half (p8k2): two private connections (spot and futures, each
  with its own private bullet token, POST /api/v1/bullet-private signed by
  the library, key version 2) with /spotMarket/tradeOrdersV2,
  /account/balance, /contractMarket/tradeOrders, /contractAccount/wallet
  and /contract/positionAll; REST orders (spot HF, futures), cancel by
  client id, cancel all per symbol, spot modify (amend, new order id),
  queries by client id, fills with fee (the pushes have none), balances,
  positions, position mode (one way only), cross leverage, margin mode and
  the spot account fee rates. Futures have no amend in the Classic API.
  A filled quantity above the fills applied (reconcile or query by client
  id) reads every fills page of the order, a repeated trade id dropped, so
  fills made while a private stream was down arrive too.

  Threads: as the Bybit adapter. Socket events only queue (PushInbound on
  the channels below); the sinks, the stream table, the markets, the held
  messages and the tickers belong to the engine worker. }

interface

uses
  System.SysUtils, System.Classes, System.SyncObjs, System.StrUtils,
  System.Generics.Collections,
  // sgc
  sgcWebSocket_Types, sgcTCP_Classes, sgcWebSocket_Classes,
  sgcWebSocket_Classes_Indy, sgcWebSocket, sgcWebSocket_APIs, sgcHTTP_API,
  sgcHTTP_API_Kucoin, sgcWebSocket_API_Kucoin, sgcTrader_Decimal,
  sgcTrader_Types, sgcTrader_Instruments, sgcTrader_OrderBook,
  sgcTrader_Candles, sgcTrader_RateLimit, sgcTrader_Clock, sgcTrader_Broker,
  sgcTrader_Timeouts,
  sgcTrader_Kucoin_Parse;

const
  { clientOid: up to 40 letters, digits, "_" and "-" }
  CS_SGCTRADER_KUCOIN_CLIENT_ID_LEN = 40;
  { a local pace of the uplink frames of one connection (one topic per
    frame): 8 per 1250 ms }
  CS_SGCTRADER_KUCOIN_WS_MAX_MESSAGES = 8;
  CS_SGCTRADER_KUCOIN_WS_WINDOW_MS = 1250;
  CS_SGCTRADER_KUCOIN_WS_BATCH = 1;
  CS_SGCTRADER_KUCOIN_SPOT_KLINE_LIMIT = 1500;
  CS_SGCTRADER_KUCOIN_FUTURES_KLINE_LIMIT = 500;
  CS_SGCTRADER_KUCOIN_MAX_CANDLE_PAGES = 50;
  { fills pages: https://www.kucoin.com/docs-new/rest/spot-trading/orders/
    get-trade-history (limit at most 100, lastId) and .../futures-trading/
    orders/get-trade-history (pageSize at most 1000, currentPage) }
  CS_SGCTRADER_KUCOIN_SPOT_FILLS_LIMIT = 100;
  CS_SGCTRADER_KUCOIN_FUTURES_FILLS_LIMIT = 1000;
  CS_SGCTRADER_KUCOIN_MAX_FILL_PAGES = 20;
  { spot messages held per book while it waits for its snapshot }
  CS_SGCTRADER_KUCOIN_HELD_MAX = 5000;
  { a local limit of the REST requests (bucket "rest") }
  CS_SGCTRADER_KUCOIN_BUCKET_REST = 'rest';
  CS_SGCTRADER_KUCOIN_REST_PER_WINDOW = 50;
  CS_SGCTRADER_KUCOIN_REST_WINDOW_MS = 5000;
  CS_SGCTRADER_KUCOIN_RECONNECT_FIRST_S = 2;
  CS_SGCTRADER_KUCOIN_RECONNECT_MAX_S = 60;
  { inbound channels }
  CS_SGCTRADER_KUCOIN_CH_SPOT = 'spot';
  CS_SGCTRADER_KUCOIN_CH_SPOT_CONN = 'spotconn';
  CS_SGCTRADER_KUCOIN_CH_FUTURES = 'futures';
  CS_SGCTRADER_KUCOIN_CH_FUTURES_CONN = 'futuresconn';
  { private channels (the replay marks them private) }
  CS_SGCTRADER_KUCOIN_CH_SPOT_PRIV = 'spotpriv';
  CS_SGCTRADER_KUCOIN_CH_SPOT_PRIV_CONN = 'spotprivconn';
  CS_SGCTRADER_KUCOIN_CH_FUTURES_PRIV = 'futpriv';
  CS_SGCTRADER_KUCOIN_CH_FUTURES_PRIV_CONN = 'futprivconn';
  { KC-API-KEY-VERSION of the signed requests and of the private bullet }
  CS_SGCTRADER_KUCOIN_API_KEY_VERSION = '2';
  { symbols per GET /api/v1/trade-fees }
  CS_SGCTRADER_KUCOIN_FEE_SYMBOLS = 10;
  { conn items }
  CS_SGCTRADER_KUCOIN_CONN_UP = 'up';
  CS_SGCTRADER_KUCOIN_CONN_DOWN = 'down';
  CS_SGCTRADER_KUCOIN_CONN_ERROR = 'error ';
  CS_SGCTRADER_KUCOIN_CONN_CLOSED = 'closed ';

type
  TsgcTraderKucoinEndpoint = (kepSpot, kepFutures, kepSpotPrivate,
    kepFuturesPrivate);

  TsgcTraderBroker_Kucoin = class(TsgcTraderBroker)
  private type
    TStreamEntry = record
      Symbol: string;
      Stream: TsgcTraderStream;
      Endpoint: TsgcTraderKucoinEndpoint;
      Topic: string;
      Sent: Boolean;
    end;

    TSink = class
    private
      FBroker: TsgcTraderBroker_Kucoin;
      FWS: TsgcWS_API_Kucoin_Base;
      FClient: TsgcWebSocketClient;
      FEndpoint: TsgcTraderKucoinEndpoint;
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
    FSinks: array [TsgcTraderKucoinEndpoint] of TSink;
    FRetired: TsgcTraderRetiredSinks;
    FGens: array [TsgcTraderKucoinEndpoint] of Integer;
    { engine worker only }
    FUp: array [TsgcTraderKucoinEndpoint] of Boolean;
    FWelcome: array [TsgcTraderKucoinEndpoint] of Boolean;
    FPublicLive: Boolean;
    FReqId: Integer;
    { key: endpoint name + "|" + topic }
    FStreams: TDictionary<string, TStreamEntry>;
    FPacers: array [TsgcTraderKucoinEndpoint] of TsgcTraderStreamPacer;
    FMarkets: array [TsgcTraderKucoinEndpoint] of TList<TsgcTraderKucoinMarket>;
    { the merged tickers and funding by unified symbol }
    FTickers: TDictionary<string, TsgcTraderTicker>;
    FFunding: TDictionary<string, TsgcTraderKucoinFunding>;
    { spot messages of a book that waits for its snapshot, by unified symbol }
    FHeld: TObjectDictionary<string, TList<string>>;
    FBook: TsgcTraderKucoinBookUpdate;
    FStaleRows: Int64;
    { credentials, any thread under FCredLock }
    FCredLock: TCriticalSection;
    FApiKey: string;
    FApiSecret: string;
    FPassphrase: string;
    { engine worker only }
    FPendingAcks: array [TsgcTraderKucoinEndpoint] of Integer;
    FPrivateConnected: Boolean;
    FPrivateReady: Boolean;
    { the futures account is in hedge mode: futures orders are refused }
    FHedgeMode: Boolean;
    { spot orders being modified: client id to the replaced order id }
    FAmending: TDictionary<string, string>;
    { exchange order id and trade id of the fills already applied }
    FFillIds: TDictionary<string, Boolean>;
    { sum of the fill quantities applied, by exchange order id }
    FFillQty: TDictionary<string, TsgcTraderDecimal>;
    { futures: the leverage and margin mode set by the user, by symbol }
    FLeverage: TDictionary<string, Integer>;
    FMarginModes: TDictionary<string, TsgcTraderMarginMode>;
    function DoWeight: TsgcTraderRateCost;
    function DoFetch(aClient: TObject; const aKey: string; aFutures: Boolean;
      const aPath, aParams: string): string;
    function DoRestError(const aWhat, aSymbol: string): TsgcTraderRestError;
    function DoStreamKey(aEndpoint: TsgcTraderKucoinEndpoint;
      const aTopic: string): string;
    function DoEndpointOf(const aInstrument: TsgcTraderInstrument)
      : TsgcTraderKucoinEndpoint;
    procedure DoCandlePage(const aSymbol: string;
      const aMarket: TsgcTraderKucoinMarket; aInterval: TsgcTraderInterval;
      aEndTime: Int64; aRemaining, aPage: Integer);
    function DoCreateSink(aEndpoint: TsgcTraderKucoinEndpoint): TSink;
    procedure DoRetire(aEndpoint: TsgcTraderKucoinEndpoint);
    procedure DoConnect(aEndpoint: TsgcTraderKucoinEndpoint);
    procedure DoSocketPush(const aChannel, aRaw: string);
    { engine worker }
    procedure DoWriteFrame(aEndpoint: TsgcTraderKucoinEndpoint;
      const aType, aTopic: string);
    procedure DoSendPending(aEndpoint: TsgcTraderKucoinEndpoint);
    procedure DoResyncBooks(aEndpoint: TsgcTraderKucoinEndpoint);
    function DoMakePacedSend(aEndpoint: TsgcTraderKucoinEndpoint)
      : TsgcTraderStreamSend;
    procedure DoPacedSend(aEndpoint: TsgcTraderKucoinEndpoint;
      aSubscribe: Boolean; const aTopics: TArray<string>);
    function DoMarketOf(aEndpoint: TsgcTraderKucoinEndpoint;
      const aNativeSymbol: string; out aMarket: TsgcTraderKucoinMarket)
      : Boolean;
    procedure DoHold(const aSymbol, aRaw: string);
    procedure DoApplySpot(const aMarket: TsgcTraderKucoinMarket;
      const aRaw: string; aLastId: Int64);
    procedure DoFlushHeld(const aSymbol: string);
    procedure DoHandleBook(const aMarket: TsgcTraderKucoinMarket;
      const aRaw: string);
    procedure DoHandleFunding(const aMarket: TsgcTraderKucoinMarket;
      const aRaw: string);
    procedure DoHandlePublic(aEndpoint: TsgcTraderKucoinEndpoint;
      const aRaw: string);
    procedure DoHandleConn(aEndpoint: TsgcTraderKucoinEndpoint;
      const aRaw: string);
    function DoFetchSigned(aClient: TObject; const aKey: string;
      aFutures: Boolean;
      const aCall: TFunc<TsgcHTTP_API_Kucoin, string>): string;
    function DoFetchPrivate(aClient: TObject; const aKey: string;
      aFutures: Boolean; const aMethod, aPathQuery, aBody: string): string;
    function DoVenueError(E: Exception; out aCode, aMsg: string): Boolean;
    function DoIsDefinite(E: Exception): Boolean;
    procedure DoPenalize(E: Exception);
    function DoErrorText(E: Exception): string;
    procedure DoOrderError(const aClientOrderId, aSymbol: string; E: Exception);
    function DoMapRow(const aRow: TsgcTraderKucoinOrder; aFutures: Boolean;
      out aOrder: TsgcTraderOrder; out aFill: TsgcTraderFill): Boolean;
    function DoMapPosition(const aRow: TsgcTraderKucoinPosition;
      out aPosition: TsgcTraderPosition): Boolean;
    function DoMarginModeText(const aSymbol: string): string;
    function DoLeverageOf(const aSymbol: string): Integer;
    procedure DoSubscribePrivate(aEndpoint: TsgcTraderKucoinEndpoint);
    procedure DoCheckPrivateReady;
    procedure DoHandlePrivateConn(aEndpoint: TsgcTraderKucoinEndpoint;
      const aRaw: string);
    procedure DoHandlePrivate(aEndpoint: TsgcTraderKucoinEndpoint;
      const aRaw: string);
    procedure DoHandleOrderPush(aFutures: Boolean; const aRaw: string);
    procedure DoLoadFill(const aFill: TsgcTraderFill; aFutures: Boolean;
      const aNativeSymbol: string);
    procedure DoApplyFillOnce(const aFill: TsgcTraderFill);
    procedure DoCheckFills(const aOrder: TsgcTraderOrder);
    procedure DoFetchFills(const aOrder: TsgcTraderOrder);
    procedure DoLoadFees;
    procedure DoAmended(const aClientOrderId, aNewOrderId: string;
      const aNewPrice, aNewQty: TsgcTraderDecimal);
    procedure DoCancelVenue(const aSymbol: string; const aIds: TArray<string>;
      aStops: Boolean);
    procedure DoCancelUnknown(const aClientOrderId, aReason: string);
    procedure DoCancelNotFound(const aClientOrderId, aSymbol: string);
    procedure DoQueryByClientId(const aOrder: TsgcTraderOrder;
      aAfterCancel: Boolean);
    procedure DoUpdatePositions(const aSymbol: string; aLeverage: Integer;
      aSetMode: Boolean; aMode: TsgcTraderMarginMode);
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
    procedure DoReconcile(aGeneration: Integer); override;
    procedure DoSendOrder(const aOrder: TsgcTraderOrder); override;
    procedure DoSendCancel(const aOrder: TsgcTraderOrder); override;
    procedure DoQueryOrder(const aOrder: TsgcTraderOrder); override;
    procedure DoResyncBook(const aSymbol: string); override;
    function DoDropPublic: Boolean; override;
    function DoPublicKeepAliveMs: Int64; override;
    function DoSequencePolicy(const aSymbol: string)
      : TsgcTraderBookSeqPolicy; override;
    function DoCanAmend(const aOrder: TsgcTraderOrder): Boolean; override;
    procedure DoSendAmend(const aOrder: TsgcTraderOrder;
      const aNewPrice, aNewQty: TsgcTraderDecimal); override;
    function DoSendCancelAll(const aSymbol: string;
      const aOrders: TArray<TsgcTraderOrder>): Boolean; override;
    procedure DoSetLeverage(const aSymbol: string; aLeverage: Integer);
      override;
    procedure DoSetMarginMode(const aSymbol: string;
      aMode: TsgcTraderMarginMode); override;
  public
    constructor Create(const aBrokerId, aProfile: string;
      const aTimeSource: TsgcTraderTimeSource = nil);
    destructor Destroy; override;
    { spot rows dropped as stale by the parse step (engine worker) }
    property StaleRows: Int64 read FStaleRows;
    { the API key, secret and passphrase of a KuCoin key (version 2) }
    procedure SetCredentials(const aApiKey, aApiSecret, aPassphrase: string);
    function SupportedOrderKinds: TsgcTraderOrderKinds; override;
  end;

  { the topics of a subscription; a futures ticker is /contractMarket/ticker
    plus /contract/instrument; raises EsgcTraderBroker for an interval the
    market does not offer }
function sgcTraderKucoinTopics(const aNativeSymbol: string; aFutures: Boolean;
  aStream: TsgcTraderStream; aInterval: TsgcTraderInterval): TArray<string>;
{ a subscribe or unsubscribe frame of a public topic }
function sgcTraderKucoinFrame(const aId, aType, aTopic: string): string;
{ configures the client and the KuCoin API component as the adapter runs
  them and links them }
procedure sgcTraderKucoinSetupSocket(aClient: TsgcWebSocketClient;
  aWS: TsgcWS_API_Kucoin_Base);

{ the KC-API headers the library adds to a signed request (GetAuthHeaders of
  sgcHTTP_API_Kucoin, key version 2), for the signature tests }
function sgcTraderKucoinAuthHeaders(const aKey, aSecret, aPassphrase, aMethod,
  aPath, aBody: string): string;

implementation

uses
  System.RegularExpressions, // sgc
  sgcWebSocket_Client_Base, sgcTrader_Log;

const
  CS_SGCTRADER_KUCOIN_QUIESCE_MS = 30000;
  CS_ENDPOINT_NAME: array [TsgcTraderKucoinEndpoint] of string = ('spot',
    'futures', 'spot private', 'futures private');

type
  { exposes the protected NotifyEvents of the component }
  TsgcTraderKucoinWSAccess = class(TsgcWS_API_Kucoin_Base);

  TsgcTraderKucoinClient = class(TsgcTraderWSClient)
  end;

  TsgcTraderKucoinLevels = array [0 .. $FFFFFF] of TsgcTraderBookLevel;
  PsgcTraderKucoinLevels = ^TsgcTraderKucoinLevels;

  { the public GET of the sgcWebSockets clients with an exact query }
  TsgcTraderKucoinSpotRest = class(TsgcHTTP_API_Kucoin_Rest)
  public
    function Send(const aPath, aParams: string): string;
    function SendPrivate(const aMethod, aPathQuery, aBody: string): string;
    function AuthHeaders(const aMethod, aPath, aBody: string): string;
  end;

  TsgcTraderKucoinFuturesRest = class(TsgcHTTP_API_Kucoin_Futures_Rest)
  public
    function Send(const aPath, aParams: string): string;
    function SendPrivate(const aMethod, aPathQuery, aBody: string): string;
  end;

  { the REST client of a worker: one component per host }
  TsgcTraderKucoinRest = class
  private
    FSpot: TsgcTraderKucoinSpotRest;
    FFutures: TsgcTraderKucoinFuturesRest;
  public
    constructor Create;
    destructor Destroy; override;
  end;

function TsgcTraderKucoinSpotRest.Send(const aPath, aParams: string): string;
begin
  Result := DoHTTP_GET(aPath, aParams);
end;

function TsgcTraderKucoinFuturesRest.Send(const aPath, aParams: string): string;
begin
  Result := DoHTTP_GET(aPath, aParams);
end;

function TsgcTraderKucoinSpotRest.SendPrivate(const aMethod, aPathQuery,
  aBody: string): string;
begin
  if aMethod = 'POST' then
    Result := DoHTTP_POST_PRIVATE(aPathQuery, aBody)
  else if aMethod = 'DELETE' then
    Result := DoHTTP_DELETE_PRIVATE(aPathQuery, aBody)
  else
    Result := DoHTTP_GET_PRIVATE(aPathQuery);
end;

function TsgcTraderKucoinSpotRest.AuthHeaders(const aMethod, aPath,
  aBody: string): string;
var
  oList: TStringList;
begin
  oList := TStringList.Create;
  try
    GetAuthHeaders(aMethod, aPath, aBody, oList);
    Result := oList.Text;
  finally
    oList.Free;
  end;
end;

function TsgcTraderKucoinFuturesRest.SendPrivate(const aMethod, aPathQuery,
  aBody: string): string;
begin
  if aMethod = 'POST' then
    Result := DoHTTP_POST_PRIVATE(aPathQuery, aBody)
  else if aMethod = 'DELETE' then
    Result := DoHTTP_DELETE_PRIVATE(aPathQuery, aBody)
  else
    Result := DoHTTP_GET_PRIVATE(aPathQuery);
end;

function sgcTraderKucoinAuthHeaders(const aKey, aSecret, aPassphrase, aMethod,
  aPath, aBody: string): string;
var
  oRest: TsgcTraderKucoinSpotRest;
begin
  oRest := TsgcTraderKucoinSpotRest.Create(nil);
  try
    oRest.KucoinOptions.ApiKey := aKey;
    oRest.KucoinOptions.ApiSecret := aSecret;
    oRest.KucoinOptions.ApiPassphrase := aPassphrase;
    oRest.KucoinOptions.ApiVersion := CS_SGCTRADER_KUCOIN_API_KEY_VERSION;
    Result := oRest.AuthHeaders(aMethod, aPath, aBody);
  finally
    oRest.Free;
  end;
end;

type
  { a refusal of the venue: HTTP 200 (or 4xx) with a code other than
    200000 }
  EsgcTraderKucoinVenue = class(EsgcTraderBroker)
  private
    FCode: string;
    FMsg: string;
  public
    constructor Create(const aCode, aMsg: string);
    property Code: string read FCode;
    property Msg: string read FMsg;
  end;

constructor EsgcTraderKucoinVenue.Create(const aCode, aMsg: string);
begin
  inherited Create('KuCoin ' + aCode + ' ' + aMsg);
  FCode := aCode;
  FMsg := aMsg;
end;

constructor TsgcTraderKucoinRest.Create;
begin
  inherited;
  FSpot := TsgcTraderKucoinSpotRest.Create(nil);
  FFutures := TsgcTraderKucoinFuturesRest.Create(nil);
  // SChannel as the WebSocket clients: the app ships no OpenSSL libraries
  FSpot.TLSOptions.IOHandler := iohSChannel;
  sgcTraderSetRestTimeouts(FSpot);
  FFutures.TLSOptions.IOHandler := iohSChannel;
  sgcTraderSetRestTimeouts(FFutures);
end;

destructor TsgcTraderKucoinRest.Destroy;
begin
  FFutures.Free;
  FSpot.Free;
  inherited;
end;

const
  { the futures ticker V1 topic, channel kcfpcSymbolTicker of the library }
  CS_SGCTRADER_KUCOIN_FUTURES_TICKER = '/contractMarket/ticker:';

function sgcTraderKucoinTopics(const aNativeSymbol: string; aFutures: Boolean;
  aStream: TsgcTraderStream; aInterval: TsgcTraderInterval): TArray<string>;
var
  vInterval: string;
begin
  case aStream of
    stBook:
      if aFutures then
        Result := ['/contractMarket/level2:' + aNativeSymbol]
      else
        Result := ['/market/level2:' + aNativeSymbol];
    stTrades:
      if aFutures then
        Result := ['/contractMarket/execution:' + aNativeSymbol]
      else
        Result := ['/market/match:' + aNativeSymbol];
    stTicker:
      if aFutures then
        Result := [CS_SGCTRADER_KUCOIN_FUTURES_TICKER + aNativeSymbol,
          '/contract/instrument:' + aNativeSymbol]
      else
        Result := ['/market/ticker:' + aNativeSymbol];
  else
    begin
      vInterval := sgcTraderKucoinIntervalName(aInterval, aFutures);
      if vInterval = '' then
        raise EsgcTraderBroker.Create('KuCoin has no candles of this interval');
      if aFutures then
        Result := ['/contractMarket/limitCandle:' + aNativeSymbol + '_' +
          vInterval]
      else
        Result := ['/market/candles:' + aNativeSymbol + '_' + vInterval];
    end;
  end;
end;

function sgcTraderKucoinFrame(const aId, aType, aTopic: string): string;
begin
  Result := '{"id":"' + aId + '","type":"' + aType + '","topic":"' + aTopic +
    '","privateChannel":false,"response":true}';
end;

procedure sgcTraderKucoinSetupSocket(aClient: TsgcWebSocketClient;
  aWS: TsgcWS_API_Kucoin_Base);
begin
  aClient.NotifyEvents := neNoSync;
  aClient.TLSOptions.IOHandler := iohSChannel;
  sgcTraderSetConnectTimeouts(aClient);
  aClient.WatchDog.Interval := CS_SGCTRADER_KUCOIN_RECONNECT_FIRST_S;
  aClient.WatchDog.MaxInterval := CS_SGCTRADER_KUCOIN_RECONNECT_MAX_S;
  aClient.WatchDog.Backoff := wdbExponential;
  aClient.WatchDog.BackoffMultiplier := 2;
  aClient.WatchDog.Jitter := 0;
  aClient.WatchDog.Attempts := 0;
  aClient.WatchDog.Enabled := True;
  TsgcTraderKucoinWSAccess(aWS).NotifyEvents := neNoSync;
  // ... the adapter sends every topic again after the next welcome
  aWS.Kucoin.Resubscribe := False;
  aWS.Client := aClient;
end;

{ TsgcTraderBroker_Kucoin.TSink }

destructor TsgcTraderBroker_Kucoin.TSink.Destroy;
begin
  if FClient <> nil then
  begin
    FClient.WatchDog.Enabled := False;
    TsgcTraderWSClient(FClient).WaitIdle(CS_SGCTRADER_KUCOIN_QUIESCE_MS);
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

function TsgcTraderBroker_Kucoin.TSink.DoCurrent: Boolean;
begin
  Result := FGeneration = FBroker.FGens[FEndpoint];
end;

procedure TsgcTraderBroker_Kucoin.TSink.DoPush(const aChannel, aRaw: string);
begin
  if DoCurrent then
    FBroker.DoSocketPush(aChannel, aRaw);
end;

procedure TsgcTraderBroker_Kucoin.TSink.DoStart;
begin
  TsgcTraderWSClient(FClient).Request(True);
end;

procedure TsgcTraderBroker_Kucoin.TSink.DoStop;
begin
  TsgcTraderWSClient(FClient).Request(False);
end;

function TsgcTraderBroker_Kucoin.TSink.DoStopped: Boolean;
begin
  // ... Active reads the connection pointer of the client, it does not
  // ... touch the socket
  Result := (FClient = nil) or (TsgcTraderWSClient(FClient).Idle and
    not FClient.Active);
end;

procedure TsgcTraderBroker_Kucoin.TSink.OnConnect(Connection: TsgcWSConnection);
begin
  if DoCurrent then
    DoPush(FConnChannel, CS_SGCTRADER_KUCOIN_CONN_UP)
  else
    DoStop;
end;

procedure TsgcTraderBroker_Kucoin.TSink.OnDisconnect
  (Connection: TsgcWSConnection; Code: Integer);
begin
  DoPush(FConnChannel, CS_SGCTRADER_KUCOIN_CONN_DOWN);
end;

procedure TsgcTraderBroker_Kucoin.TSink.OnMessage(Connection: TsgcWSConnection;
  const Text: string);
begin
  DoPush(FDataChannel, Text);
end;

procedure TsgcTraderBroker_Kucoin.TSink.OnError(Connection: TsgcWSConnection;
  const Error: string);
begin
  DoPush(FConnChannel, CS_SGCTRADER_KUCOIN_CONN_ERROR + Error);
end;

procedure TsgcTraderBroker_Kucoin.TSink.OnException
  (Connection: TsgcWSConnection; E: Exception);
begin
  DoPush(FConnChannel, sgcTraderSocketExceptionItem(E,
    CS_SGCTRADER_KUCOIN_CONN_ERROR, CS_SGCTRADER_KUCOIN_CONN_CLOSED));
end;

procedure TsgcTraderBroker_Kucoin.TSink.OnBeforeWatchDog(Sender: TObject;
  var Handled: Boolean);
begin
  Handled := True;
  if DoCurrent and not FClient.Active then
    DoStart;
end;

{ TsgcTraderBroker_Kucoin }

constructor TsgcTraderBroker_Kucoin.Create(const aBrokerId, aProfile: string;
  const aTimeSource: TsgcTraderTimeSource);
var
  vEndpoint: TsgcTraderKucoinEndpoint;
begin
  inherited Create(aBrokerId, aProfile, aTimeSource);
  // ... amend is the spot modify (a new order id, the same client id);
  // ... futures have no amend: DoCanAmend makes it a cancel and replace
  // ... with a new client id; no order entry on a
  // ... socket, no brackets, no sandbox or demo
  SetCapabilities([bcSpot, bcLinearPerp, bcAmend, bcLeverage, bcMarginMode],
    CS_SGCTRADER_KUCOIN_CLIENT_ID_LEN);
  RateLimiter.AddBucket(CS_SGCTRADER_KUCOIN_BUCKET_REST,
    CS_SGCTRADER_KUCOIN_REST_PER_WINDOW, CS_SGCTRADER_KUCOIN_REST_WINDOW_MS);
  FStreams := TDictionary<string, TStreamEntry>.Create;
  FTickers := TDictionary<string, TsgcTraderTicker>.Create;
  FFunding := TDictionary<string, TsgcTraderKucoinFunding>.Create;
  FHeld := TObjectDictionary < string, TList < string >>.Create([doOwnsValues]);
  for vEndpoint := Low(TsgcTraderKucoinEndpoint)
    to High(TsgcTraderKucoinEndpoint) do
  begin
    FPacers[vEndpoint] := TsgcTraderStreamPacer.Create
      (CS_SGCTRADER_KUCOIN_WS_MAX_MESSAGES, CS_SGCTRADER_KUCOIN_WS_WINDOW_MS,
      CS_SGCTRADER_KUCOIN_WS_BATCH, DoMakePacedSend(vEndpoint), function: Int64
      begin
        Result := Int64(TThread.GetTickCount64);
      end);
    FMarkets[vEndpoint] := TList<TsgcTraderKucoinMarket>.Create;
  end;
  FRetired := TsgcTraderRetiredSinks.Create;
  FBook.Init(16);
  FCredLock := TCriticalSection.Create;
  FAmending := TDictionary<string, string>.Create;
  FFillIds := TDictionary<string, Boolean>.Create;
  FFillQty := TDictionary<string, TsgcTraderDecimal>.Create;
  FLeverage := TDictionary<string, Integer>.Create;
  FMarginModes := TDictionary<string, TsgcTraderMarginMode>.Create;
end;

destructor TsgcTraderBroker_Kucoin.Destroy;
var
  vEndpoint: TsgcTraderKucoinEndpoint;
begin
  inherited;
  for vEndpoint := High(TsgcTraderKucoinEndpoint)
    downto Low(TsgcTraderKucoinEndpoint) do
    DoRetire(vEndpoint);
  FRetired.Free;
  for vEndpoint := Low(TsgcTraderKucoinEndpoint)
    to High(TsgcTraderKucoinEndpoint) do
  begin
    FMarkets[vEndpoint].Free;
    FPacers[vEndpoint].Free;
  end;
  FHeld.Free;
  FFunding.Free;
  FTickers.Free;
  FStreams.Free;
  FMarginModes.Free;
  FLeverage.Free;
  FAmending.Free;
  FFillIds.Free;
  FFillQty.Free;
  FCredLock.Free;
end;

function TsgcTraderBroker_Kucoin.DoWeight: TsgcTraderRateCost;
begin
  Result := TsgcTraderRateCost.Create(CS_SGCTRADER_KUCOIN_BUCKET_REST, 1);
end;

function TsgcTraderBroker_Kucoin.DoFetch(aClient: TObject; const aKey: string;
aFutures: Boolean; const aPath, aParams: string): string;
var
  vPath, vParams: string;
  vFutures: Boolean;
begin
  vPath := aPath;
  vParams := aParams;
  vFutures := aFutures;
  Result := FetchRest(aClient, aKey, function(aRestClient: TObject): string
    begin
      try
        if vFutures then
          Result := TsgcTraderKucoinRest(aRestClient)
            .FFutures.Send(vPath, vParams)
        else
          Result := TsgcTraderKucoinRest(aRestClient).FSpot.Send(vPath,
            vParams);
      except
        on E: EsgcHTTPAPIProtocolException do
          raise EsgcTraderBrokerHttp.Create(E.ErrorCode, E.RetryAfterMs,
            E.ErrorMessage);
      end;
    end);
end;

function TsgcTraderBroker_Kucoin.DoRestError(const aWhat, aSymbol: string)
  : TsgcTraderRestError;
var
  vWhat, vSymbol: string;
begin
  vWhat := aWhat;
  vSymbol := aSymbol;
  Result := procedure(E: Exception)
    var
      vCode, vMsg, vText: string;
    begin
      vText := E.Message;
      if (E is EsgcTraderBrokerHttp) then
      begin
        vText := 'HTTP ' + IntToStr(EsgcTraderBrokerHttp(E).Status);
        if sgcTraderKucoinParseError(EsgcTraderBrokerHttp(E).Body, vCode, vMsg)
        then
          vText := vText + ' ' + vCode + ' ' + vMsg;
      end;
      ReportMessage(bekError, vSymbol, vWhat + ': ' + vText);
    end;
end;

function TsgcTraderBroker_Kucoin.DoStreamKey
  (aEndpoint: TsgcTraderKucoinEndpoint; const aTopic: string): string;
begin
  Result := CS_ENDPOINT_NAME[aEndpoint] + '|' + aTopic;
end;

function TsgcTraderBroker_Kucoin.DoEndpointOf(const aInstrument
  : TsgcTraderInstrument): TsgcTraderKucoinEndpoint;
begin
  if aInstrument.Kind = tmkSpot then
    Result := kepSpot
  else
    Result := kepFutures;
end;

function TsgcTraderBroker_Kucoin.DoCreateSink
  (aEndpoint: TsgcTraderKucoinEndpoint): TSink;
var
  vClient: TsgcTraderKucoinClient;
begin
  Result := TSink.Create;
  try
    Result.FBroker := Self;
    Result.FEndpoint := aEndpoint;
    Result.FGeneration := TInterlocked.Increment(FGens[aEndpoint]);
    case aEndpoint of
      kepSpot:
        begin
          Result.FConnChannel := CS_SGCTRADER_KUCOIN_CH_SPOT_CONN;
          Result.FDataChannel := CS_SGCTRADER_KUCOIN_CH_SPOT;
          Result.FWS := TsgcWS_API_Kucoin.Create(nil);
        end;
      kepFutures:
        begin
          Result.FConnChannel := CS_SGCTRADER_KUCOIN_CH_FUTURES_CONN;
          Result.FDataChannel := CS_SGCTRADER_KUCOIN_CH_FUTURES;
          Result.FWS := TsgcWS_API_Kucoin_Futures.Create(nil);
        end;
      kepSpotPrivate:
        begin
          Result.FConnChannel := CS_SGCTRADER_KUCOIN_CH_SPOT_PRIV_CONN;
          Result.FDataChannel := CS_SGCTRADER_KUCOIN_CH_SPOT_PRIV;
          Result.FWS := TsgcWS_API_Kucoin.Create(nil);
        end;
    else
      begin
        Result.FConnChannel := CS_SGCTRADER_KUCOIN_CH_FUTURES_PRIV_CONN;
        Result.FDataChannel := CS_SGCTRADER_KUCOIN_CH_FUTURES_PRIV;
        Result.FWS := TsgcWS_API_Kucoin_Futures.Create(nil);
      end;
    end;
    if aEndpoint in [kepSpotPrivate, kepFuturesPrivate] then
    begin
      // ... with a key the component asks for the private bullet token
      FCredLock.Enter;
      try
        Result.FWS.Kucoin.ApiKey := FApiKey;
        Result.FWS.Kucoin.ApiSecret := FApiSecret;
        Result.FWS.Kucoin.ApiPassphrase := FPassphrase;
        Result.FWS.Kucoin.ApiVersion := CS_SGCTRADER_KUCOIN_API_KEY_VERSION;
      finally
        FCredLock.Leave;
      end;
    end;
    vClient := TsgcTraderKucoinClient.Create(nil);
    Result.FClient := vClient;
    vClient.OnConnect := Result.OnConnect;
    vClient.OnDisconnect := Result.OnDisconnect;
    vClient.OnMessage := Result.OnMessage;
    vClient.OnError := Result.OnError;
    vClient.OnException := Result.OnException;
    vClient.OnBeforeWatchDog := Result.OnBeforeWatchDog;
    sgcTraderKucoinSetupSocket(vClient, Result.FWS);
  except
    Result.Free;
    raise;
  end;
end;

procedure TsgcTraderBroker_Kucoin.DoRetire(aEndpoint: TsgcTraderKucoinEndpoint);
var
  vSink: TSink;
begin
  vSink := FSinks[aEndpoint];
  if vSink = nil then
    Exit;
  FSinks[aEndpoint] := nil;
  TInterlocked.Increment(FGens[aEndpoint]);
  vSink.FClient.WatchDog.Enabled := False;
  vSink.DoStop;
  FRetired.Add(vSink, vSink.DoStopped);
end;

procedure TsgcTraderBroker_Kucoin.DoConnect
  (aEndpoint: TsgcTraderKucoinEndpoint);
begin
  if FSinks[aEndpoint] = nil then
    FSinks[aEndpoint] := DoCreateSink(aEndpoint);
  FSinks[aEndpoint].DoStart;
end;

procedure TsgcTraderBroker_Kucoin.DoSocketPush(const aChannel, aRaw: string);
begin
  PushInbound(aChannel, Clock.LocalNow, aRaw,
    (aChannel = CS_SGCTRADER_KUCOIN_CH_SPOT_PRIV) or
    (aChannel = CS_SGCTRADER_KUCOIN_CH_SPOT_PRIV_CONN) or
    (aChannel = CS_SGCTRADER_KUCOIN_CH_FUTURES_PRIV) or
    (aChannel = CS_SGCTRADER_KUCOIN_CH_FUTURES_PRIV_CONN));
end;

procedure TsgcTraderBroker_Kucoin.DoConnectPublic;
begin
  DoConnect(kepSpot);
  DoConnect(kepFutures);
end;

procedure TsgcTraderBroker_Kucoin.DoConnectPrivate;
begin
  // ... two private connections, each with its own private bullet token
  DoConnect(kepSpotPrivate);
  DoConnect(kepFuturesPrivate);
end;

procedure TsgcTraderBroker_Kucoin.DoDisconnect;
var
  vKeys: TArray<string>;
  vEntry: TStreamEntry;
  vEndpoint: TsgcTraderKucoinEndpoint;
  i: Integer;
begin
  for vEndpoint := High(TsgcTraderKucoinEndpoint)
    downto Low(TsgcTraderKucoinEndpoint) do
  begin
    DoRetire(vEndpoint);
    FUp[vEndpoint] := False;
    FWelcome[vEndpoint] := False;
    FPacers[vEndpoint].Clear;
  end;
  FPublicLive := False;
  FHeld.Clear;
  FPrivateConnected := False;
  FPrivateReady := False;
  FPendingAcks[kepSpotPrivate] := 0;
  FPendingAcks[kepFuturesPrivate] := 0;
  vKeys := FStreams.Keys.ToArray;
  for i := 0 to High(vKeys) do
  begin
    vEntry := FStreams[vKeys[i]];
    vEntry.Sent := False;
    FStreams[vKeys[i]] := vEntry;
  end;
end;

procedure TsgcTraderBroker_Kucoin.DoWriteFrame
  (aEndpoint: TsgcTraderKucoinEndpoint; const aType, aTopic: string);
var
  vSymbol: string;
begin
  if (FSinks[aEndpoint] = nil) or not FUp[aEndpoint] then
    Exit;
  Inc(FReqId);
  try
    // ... the futures ticker V1 goes through the subscribe call of the
    // futures component
    if (FSinks[aEndpoint].FWS is TsgcWS_API_Kucoin_Futures) and
      aTopic.StartsWith(CS_SGCTRADER_KUCOIN_FUTURES_TICKER) then
    begin
      vSymbol := Copy(aTopic, Length(CS_SGCTRADER_KUCOIN_FUTURES_TICKER) +
        1, MaxInt);
      if aType = 'subscribe' then
        TsgcWS_API_Kucoin_Futures(FSinks[aEndpoint].FWS)
          .SubscribeSymbolTicker(vSymbol, True)
      else
        TsgcWS_API_Kucoin_Futures(FSinks[aEndpoint].FWS).UnSubscribeSymbolTicker
          (vSymbol, True);
    end
    else
      FSinks[aEndpoint].FClient.WriteData(sgcTraderKucoinFrame(IntToStr(FReqId),
        aType, aTopic));
  except
    on E: Exception do
      ReportMessage(bekError, '', 'KuCoin ' + CS_ENDPOINT_NAME[aEndpoint] + ' '
        + aType + ': ' + E.Message);
  end;
end;

procedure TsgcTraderBroker_Kucoin.DoSendPending
  (aEndpoint: TsgcTraderKucoinEndpoint);
var
  vKeys: TArray<string>;
  vEntry: TStreamEntry;
  i: Integer;
begin
  vKeys := FStreams.Keys.ToArray;
  TArray.Sort<string>(vKeys);
  for i := 0 to High(vKeys) do
  begin
    vEntry := FStreams[vKeys[i]];
    if (vEntry.Endpoint = aEndpoint) and not vEntry.Sent then
      FPacers[aEndpoint].Subscribe(vEntry.Topic);
  end;
  FPacers[aEndpoint].Flush;
end;

procedure TsgcTraderBroker_Kucoin.DoResyncBooks
  (aEndpoint: TsgcTraderKucoinEndpoint);
var
  vEntry: TStreamEntry;
  vSymbols: TArray<string>;
  i: Integer;
begin
  vSymbols := nil;
  for vEntry in FStreams.Values do
    if (vEntry.Endpoint = aEndpoint) and vEntry.Sent and (vEntry.Stream = stBook)
    then
      vSymbols := vSymbols + [vEntry.Symbol];
  TArray.Sort<string>(vSymbols);
  for i := 0 to High(vSymbols) do
    DoResyncBook(vSymbols[i]);
end;

function TsgcTraderBroker_Kucoin.DoMakePacedSend
  (aEndpoint: TsgcTraderKucoinEndpoint): TsgcTraderStreamSend;
begin
  Result := procedure(aSubscribe: Boolean; const aNames: TArray<string>)
    begin
      DoPacedSend(aEndpoint, aSubscribe, aNames);
    end;
end;

procedure TsgcTraderBroker_Kucoin.DoPacedSend
  (aEndpoint: TsgcTraderKucoinEndpoint; aSubscribe: Boolean;
const aTopics: TArray<string>);
var
  vEntry: TStreamEntry;
  vKey: string;
  i: Integer;
begin
  // ... a topic sent before the welcome stays unsent and leaves after it
  if not FUp[aEndpoint] or not FWelcome[aEndpoint] then
    Exit;
  for i := 0 to High(aTopics) do
  begin
    if aSubscribe then
      DoWriteFrame(aEndpoint, 'subscribe', aTopics[i])
    else
      DoWriteFrame(aEndpoint, 'unsubscribe', aTopics[i]);
    if not aSubscribe then
      Continue;
    vKey := DoStreamKey(aEndpoint, aTopics[i]);
    if not FStreams.TryGetValue(vKey, vEntry) then
      Continue;
    vEntry.Sent := True;
    FStreams[vKey] := vEntry;
    // ... the snapshot after the subscribe frame: the stream is held or
    // ... buffered when it arrives
    if vEntry.Stream = stBook then
      DoResyncBook(vEntry.Symbol);
  end;
end;

procedure TsgcTraderBroker_Kucoin.DoTick;
var
  vEndpoint: TsgcTraderKucoinEndpoint;
begin
  inherited;
  // ... a stopped sink is freed once its stop has completed
  FRetired.Sweep(Clock.LocalNow);
  for vEndpoint := Low(TsgcTraderKucoinEndpoint)
    to High(TsgcTraderKucoinEndpoint) do
    if FUp[vEndpoint] and FWelcome[vEndpoint] then
      FPacers[vEndpoint].Flush;
end;

procedure TsgcTraderBroker_Kucoin.DoSubscribe(const aSymbol: string;
aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vInstrument: TsgcTraderInstrument;
  vStream: TsgcTraderStream;
  vEntry: TStreamEntry;
  vTopics: TArray<string>;
  vKey: string;
  vBook: Boolean;
  i: Integer;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) or
    (vInstrument.NativeSymbol = '') then
    raise EsgcTraderBroker.Create('unknown instrument ' + aSymbol);
  vBook := False;
  for vStream := Low(TsgcTraderStream) to High(TsgcTraderStream) do
  begin
    if not(vStream in aStreams) then
      Continue;
    vTopics := sgcTraderKucoinTopics(vInstrument.NativeSymbol,
      vInstrument.Kind = tmkLinearPerp, vStream, aInterval);
    for i := 0 to High(vTopics) do
    begin
      vEntry.Symbol := aSymbol;
      vEntry.Stream := vStream;
      vEntry.Endpoint := DoEndpointOf(vInstrument);
      vEntry.Topic := vTopics[i];
      vKey := DoStreamKey(vEntry.Endpoint, vEntry.Topic);
      if FStreams.ContainsKey(vKey) then
        Continue;
      // ... True when it cancelled a pending unsubscribe: still held
      vEntry.Sent := FPacers[vEntry.Endpoint].Subscribe(vEntry.Topic);
      FStreams.Add(vKey, vEntry);
      if vEntry.Sent and (vStream = stBook) then
        vBook := True;
    end;
  end;
  // ... no new frame for a book still held: its new store needs a snapshot
  if vBook then
    DoResyncBook(aSymbol);
end;

procedure TsgcTraderBroker_Kucoin.DoUnsubscribe(const aSymbol: string;
aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vInstrument: TsgcTraderInstrument;
  vStream: TsgcTraderStream;
  vEntry: TStreamEntry;
  vEndpoint: TsgcTraderKucoinEndpoint;
  vTopics: TArray<string>;
  vKey: string;
  i: Integer;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) then
    Exit;
  vEndpoint := DoEndpointOf(vInstrument);
  for vStream := Low(TsgcTraderStream) to High(TsgcTraderStream) do
  begin
    if not(vStream in aStreams) then
      Continue;
    vTopics := sgcTraderKucoinTopics(vInstrument.NativeSymbol,
      vInstrument.Kind = tmkLinearPerp, vStream, aInterval);
    for i := 0 to High(vTopics) do
    begin
      vKey := DoStreamKey(vEndpoint, vTopics[i]);
      if not FStreams.TryGetValue(vKey, vEntry) then
        Continue;
      FStreams.Remove(vKey);
      FPacers[vEndpoint].Unsubscribe(vEntry.Topic, vEntry.Sent);
    end;
    if vStream = stTicker then
    begin
      FTickers.Remove(aSymbol);
      FFunding.Remove(aSymbol);
    end
    else if vStream = stBook then
      FHeld.Remove(aSymbol);
  end;
end;

function TsgcTraderBroker_Kucoin.DoSequencePolicy(const aSymbol: string)
  : TsgcTraderBookSeqPolicy;
begin
  // ... ignore when LastId <= book, gap when FirstId > book + 1
  Result := bspBinanceSpot;
end;

function TsgcTraderBroker_Kucoin.DoMarketOf(aEndpoint: TsgcTraderKucoinEndpoint;
const aNativeSymbol: string; out aMarket: TsgcTraderKucoinMarket): Boolean;
var
  vInstrument: TsgcTraderInstrument;
  vKind: TsgcTraderMarketKind;
  vList: TList<TsgcTraderKucoinMarket>;
  i: Integer;
begin
  vList := FMarkets[aEndpoint];
  for i := 0 to vList.Count - 1 do
    if vList.List[i].NativeSymbol = aNativeSymbol then
    begin
      aMarket := vList.List[i];
      Exit(True);
    end;
  if aEndpoint = kepSpot then
    vKind := tmkSpot
  else
    vKind := tmkLinearPerp;
  Result := (aNativeSymbol <> '') and Instruments.TryGetByNative(BrokerId,
    vKind, aNativeSymbol, vInstrument) and aMarket.Init(vInstrument);
  if Result then
    vList.Add(aMarket);
end;

procedure TsgcTraderBroker_Kucoin.DoHold(const aSymbol, aRaw: string);
var
  vList: TList<string>;
begin
  if not FHeld.TryGetValue(aSymbol, vList) then
  begin
    vList := TList<string>.Create;
    FHeld.Add(aSymbol, vList);
  end;
  // ... past the cap the snapshot finds a gap and resyncs
  if vList.Count < CS_SGCTRADER_KUCOIN_HELD_MAX then
    vList.Add(aRaw);
end;

procedure TsgcTraderBroker_Kucoin.DoApplySpot(const aMarket
  : TsgcTraderKucoinMarket; const aRaw: string; aLastId: Int64);
begin
  if not sgcTraderKucoinWSParseLevel2(aRaw, aMarket, aLastId, FBook) then
    Exit;
  if FBook.EventTime > 0 then
    NotifyPublicMessage(FBook.EventTime);
  Inc(FStaleRows, FBook.StaleRows);
  ApplyBookDelta(aMarket.Symbol, Slice(PsgcTraderKucoinLevels(FBook.Bids)^,
    FBook.BidCount), Slice(PsgcTraderKucoinLevels(FBook.Asks)^, FBook.AskCount),
    FBook.SeqInfo);
end;

procedure TsgcTraderBroker_Kucoin.DoFlushHeld(const aSymbol: string);
var
  vPair: TPair<string, TList<string>>;
  vInstrument: TsgcTraderInstrument;
  vMarket: TsgcTraderKucoinMarket;
  vBook: TsgcTraderOrderBook;
  i, j: Integer;
begin
  if not FHeld.ContainsKey(aSymbol) then
    Exit;
  vPair := FHeld.ExtractPair(aSymbol);
  try
    if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) or
      not vMarket.Init(vInstrument) then
      Exit;
    for i := 0 to vPair.Value.Count - 1 do
    begin
      vBook := Book(aSymbol);
      if (vBook = nil) or (vBook.State <> bsSynced) then
      begin
        // ... a gap in the held messages: the rest waits for the next
        // ... snapshot
        for j := i to vPair.Value.Count - 1 do
          DoHold(aSymbol, vPair.Value[j]);
        Break;
      end;
      DoApplySpot(vMarket, vPair.Value[i], vBook.LastId);
    end;
  finally
    vPair.Value.Free;
  end;
end;

procedure TsgcTraderBroker_Kucoin.DoHandleBook(const aMarket
  : TsgcTraderKucoinMarket; const aRaw: string);
var
  vBook: TsgcTraderOrderBook;
begin
  if aMarket.Futures then
  begin
    if not sgcTraderKucoinWSParseLevel2(aRaw, aMarket, 0, FBook) then
      Exit;
    if FBook.EventTime > 0 then
      NotifyPublicMessage(FBook.EventTime);
    ApplyBookDelta(aMarket.Symbol, Slice(PsgcTraderKucoinLevels(FBook.Bids)^,
      FBook.BidCount), Slice(PsgcTraderKucoinLevels(FBook.Asks)^,
      FBook.AskCount), FBook.SeqInfo);
    Exit;
  end;
  vBook := Book(aMarket.Symbol);
  if (vBook = nil) or (vBook.State <> bsSynced) or
    FHeld.ContainsKey(aMarket.Symbol) then
    DoHold(aMarket.Symbol, aRaw)
  else
    DoApplySpot(aMarket, aRaw, vBook.LastId);
end;

procedure TsgcTraderBroker_Kucoin.DoHandleFunding(const aMarket
  : TsgcTraderKucoinMarket; const aRaw: string);
var
  vFunding: TsgcTraderKucoinFunding;
  vTime: Int64;
begin
  if not FFunding.TryGetValue(aMarket.Symbol, vFunding) then
  begin
    vFunding := Default (TsgcTraderKucoinFunding);
    vFunding.Funding.Symbol := aMarket.Symbol;
    vFunding.PeriodMs := CS_SGCTRADER_KUCOIN_FUNDING_PERIOD_MS;
  end;
  if not sgcTraderKucoinWSParseInstrument(aRaw, vFunding.Funding, vTime) then
    Exit;
  if vTime > 0 then
  begin
    NotifyPublicMessage(vTime);
    // ... the next funding time of the contract list moves on by its period
    while (vFunding.Funding.NextTime > 0) and (vFunding.PeriodMs > 0) and
      (vTime >= vFunding.Funding.NextTime) do
      Inc(vFunding.Funding.NextTime, vFunding.PeriodMs);
  end;
  FFunding.AddOrSetValue(aMarket.Symbol, vFunding);
  if vFunding.Funding.NextTime > 0 then
    ApplyFunding(vFunding.Funding);
end;

procedure TsgcTraderBroker_Kucoin.DoHandlePublic
  (aEndpoint: TsgcTraderKucoinEndpoint; const aRaw: string);
var
  vRoute: TsgcTraderKucoinRoute;
  vMarket: TsgcTraderKucoinMarket;
  vTicker: TsgcTraderTicker;
  vTrade: TsgcTraderTrade;
  vCandle: TsgcTraderCandle;
  vTime: Int64;
begin
  if not sgcTraderKucoinRoute(aRaw, vRoute) then
    Exit;
  case vRoute.Event of
    keWelcome:
      begin
        FWelcome[aEndpoint] := True;
        DoSendPending(aEndpoint);
      end;
    keError:
      ReportMessage(bekError, '', 'KuCoin ' + CS_ENDPOINT_NAME[aEndpoint] +
        ' refused: ' + aRaw);
    keLevel2:
      if DoMarketOf(aEndpoint, vRoute.NativeSymbol, vMarket) then
        DoHandleBook(vMarket, aRaw);
    keMatch:
      if DoMarketOf(aEndpoint, vRoute.NativeSymbol, vMarket) and
        sgcTraderKucoinWSParseMatch(aRaw, vMarket, vTrade) then
      begin
        NotifyPublicMessage(vTrade.Time);
        ApplyTrade(vTrade);
      end;
    keTicker:
      if DoMarketOf(aEndpoint, vRoute.NativeSymbol, vMarket) then
      begin
        if not FTickers.TryGetValue(vMarket.Symbol, vTicker) then
        begin
          vTicker := Default (TsgcTraderTicker);
          vTicker.Symbol := vMarket.Symbol;
        end;
        if sgcTraderKucoinWSParseTicker(aRaw, vMarket, vTicker) then
        begin
          if vTicker.Time > 0 then
            NotifyPublicMessage(vTicker.Time);
          FTickers.AddOrSetValue(vMarket.Symbol, vTicker);
          ApplyTicker(vTicker);
        end;
      end;
    keCandle:
      if vRoute.IntervalKnown and DoMarketOf(aEndpoint, vRoute.NativeSymbol,
        vMarket) and sgcTraderKucoinWSParseCandle(aRaw, vMarket,
        vRoute.Interval, vCandle, vTime) then
      begin
        if vTime > 0 then
          NotifyPublicMessage(vTime);
        ApplyCandle(vMarket.Symbol, vRoute.Interval, vCandle);
      end;
    keMark, keFunding:
      if DoMarketOf(aEndpoint, vRoute.NativeSymbol, vMarket) then
        DoHandleFunding(vMarket, aRaw);
  end;
end;

procedure TsgcTraderBroker_Kucoin.DoHandleConn
  (aEndpoint: TsgcTraderKucoinEndpoint; const aRaw: string);
var
  vOther: TsgcTraderKucoinEndpoint;
  vKeys: TArray<string>;
  vEntry: TStreamEntry;
  i: Integer;
begin
  if aEndpoint = kepSpot then
    vOther := kepFutures
  else
    vOther := kepSpot;
  if aRaw = CS_SGCTRADER_KUCOIN_CONN_UP then
  begin
    FUp[aEndpoint] := True;
    // ... the topics leave after the welcome message
    FWelcome[aEndpoint] := False;
    if FUp[vOther] and not FPublicLive then
    begin
      FPublicLive := True;
      NotifyPublicConnected;
      // ... the books of the connection that stayed up were reset too
      DoResyncBooks(vOther);
    end;
  end
  else if aRaw = CS_SGCTRADER_KUCOIN_CONN_DOWN then
  begin
    FUp[aEndpoint] := False;
    FWelcome[aEndpoint] := False;
    FPacers[aEndpoint].Clear;
    vKeys := FStreams.Keys.ToArray;
    for i := 0 to High(vKeys) do
    begin
      vEntry := FStreams[vKeys[i]];
      if vEntry.Endpoint <> aEndpoint then
        Continue;
      vEntry.Sent := False;
      FStreams[vKeys[i]] := vEntry;
      if (aEndpoint = kepSpot) and (vEntry.Stream = stBook) then
        FHeld.Remove(vEntry.Symbol);
    end;
    if FPublicLive then
    begin
      FPublicLive := False;
      NotifyPublicDisconnected;
    end;
  end
  else if StartsStr(CS_SGCTRADER_KUCOIN_CONN_CLOSED, aRaw) then
    sgcTraderLog.Info('KuCoin', 'the venue closed the connection, ' + Copy(aRaw,
      Length(CS_SGCTRADER_KUCOIN_CONN_CLOSED) + 1, MaxInt))
  else if StartsStr(CS_SGCTRADER_KUCOIN_CONN_ERROR, aRaw) then
    ReportMessage(bekError, '', 'KuCoin ' + CS_ENDPOINT_NAME[aEndpoint] + ': ' +
      Copy(aRaw, Length(CS_SGCTRADER_KUCOIN_CONN_ERROR) + 1, MaxInt));
end;

procedure TsgcTraderBroker_Kucoin.DoHandleMessage(const aChannel, aRaw: string;
aRecvMs: Int64);
begin
  if aChannel = CS_SGCTRADER_KUCOIN_CH_SPOT then
    DoHandlePublic(kepSpot, aRaw)
  else if aChannel = CS_SGCTRADER_KUCOIN_CH_FUTURES then
    DoHandlePublic(kepFutures, aRaw)
  else if aChannel = CS_SGCTRADER_KUCOIN_CH_SPOT_CONN then
    DoHandleConn(kepSpot, aRaw)
  else if aChannel = CS_SGCTRADER_KUCOIN_CH_FUTURES_CONN then
    DoHandleConn(kepFutures, aRaw)
  else if aChannel = CS_SGCTRADER_KUCOIN_CH_SPOT_PRIV then
    DoHandlePrivate(kepSpotPrivate, aRaw)
  else if aChannel = CS_SGCTRADER_KUCOIN_CH_FUTURES_PRIV then
    DoHandlePrivate(kepFuturesPrivate, aRaw)
  else if aChannel = CS_SGCTRADER_KUCOIN_CH_SPOT_PRIV_CONN then
    DoHandlePrivateConn(kepSpotPrivate, aRaw)
  else if aChannel = CS_SGCTRADER_KUCOIN_CH_FUTURES_PRIV_CONN then
    DoHandlePrivateConn(kepFuturesPrivate, aRaw);
end;

function TsgcTraderBroker_Kucoin.DoCreateRestClient: TObject;
begin
  Result := TsgcTraderKucoinRest.Create;
end;

procedure TsgcTraderBroker_Kucoin.DoLoadInstruments;
begin
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight, DoWeight],
    procedure(aClient: TObject)
    var
      vSpot, vFutures: TsgcTraderKucoinInstruments;
    begin
      vSpot := sgcTraderKucoinParseSpotSymbols(DoFetch(aClient,
        'GET /api/v2/symbols', False, '/api/v2/symbols', ''), BrokerId);
      vFutures := sgcTraderKucoinParseContracts(DoFetch(aClient,
        'GET /api/v1/contracts/active', True, '/api/v1/contracts/active', ''),
        BrokerId);
      PostCommand(procedure
        var
          i: Integer;
        begin
          for i := 0 to High(vFutures.Funding) do
            FFunding.AddOrSetValue(vFutures.Funding[i].Funding.Symbol,
              vFutures.Funding[i]);
          sgcTraderLog.Info('KuCoin', Format('instruments: %d spot, %d ' +
            'perpetual, %d skipped', [Length(vSpot.Instruments),
            Length(vFutures.Instruments), vSpot.Skipped + vFutures.Skipped]));
          ApplyInstruments(vSpot.Instruments + vFutures.Instruments);
        end);
    end, DoRestError('Load instruments', '')));
end;

procedure TsgcTraderBroker_Kucoin.DoResyncBook(const aSymbol: string);
var
  vInstrument: TsgcTraderInstrument;
  vMarket: TsgcTraderKucoinMarket;
  vEntry: TStreamEntry;
  vEndpoint: TsgcTraderKucoinEndpoint;
  vSymbol, vPath, vParams: string;
  vFutures: Boolean;
  vTopics: TArray<string>;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) or
    not vMarket.Init(vInstrument) then
  begin
    ReportMessage(bekError, aSymbol, 'Book snapshot: unknown instrument');
    Exit;
  end;
  vEndpoint := DoEndpointOf(vInstrument);
  vFutures := vMarket.Futures;
  vTopics := sgcTraderKucoinTopics(vInstrument.NativeSymbol, vFutures,
    stBook, ti1m);
  // ... a topic not sent yet asks for its snapshot after its subscribe
  if not FStreams.TryGetValue(DoStreamKey(vEndpoint, vTopics[0]), vEntry) or
    not vEntry.Sent then
    Exit;
  vSymbol := aSymbol;
  vParams := 'symbol=' + vInstrument.NativeSymbol;
  if vFutures then
    vPath := '/api/v1/level2/snapshot'
  else
    vPath := '/api/v1/market/orderbook/level2_100';
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vSeq, vTime: Int64;
      vBids, vAsks: TArray<TsgcTraderBookLevel>;
    begin
      sgcTraderKucoinParseSnapshot(DoFetch(aClient, 'GET ' + vPath + '?' +
        vParams, vFutures, vPath, vParams), vMarket, vSeq, vBids, vAsks, vTime);
      PostCommand(procedure
        begin
          ApplyBookSnapshot(vSymbol, vBids, vAsks, vSeq, vTime);
          // ... the spot messages held since the subscribe, rows above the
          // ... snapshot only
          if not vFutures then
            DoFlushHeld(vSymbol);
        end);
    end, DoRestError('Book snapshot', aSymbol)));
end;

procedure TsgcTraderBroker_Kucoin.DoRequestCandles(const aSymbol: string;
aInterval: TsgcTraderInterval; aEndTime: Int64; aCount: Integer);
var
  vInstrument: TsgcTraderInstrument;
  vMarket: TsgcTraderKucoinMarket;
begin
  if aCount <= 0 then
    Exit;
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) or
    not vMarket.Init(vInstrument) or
    (sgcTraderKucoinIntervalName(aInterval, vMarket.Futures) = '') then
  begin
    ReportMessage(bekError, aSymbol, 'Candles: unknown instrument or interval');
    Exit;
  end;
  DoCandlePage(aSymbol, vMarket, aInterval, aEndTime, aCount, 1);
end;

procedure TsgcTraderBroker_Kucoin.DoCandlePage(const aSymbol: string;
const aMarket: TsgcTraderKucoinMarket; aInterval: TsgcTraderInterval;
aEndTime: Int64; aRemaining, aPage: Integer);
var
  vSymbol, vPath, vParams: string;
  vMarket: TsgcTraderKucoinMarket;
  vLimit: Integer;
  vStepMs: Int64;
begin
  vSymbol := aSymbol;
  vMarket := aMarket;
  vStepMs := sgcTraderIntervalMs(aInterval);
  if vMarket.Futures then
  begin
    vLimit := CS_SGCTRADER_KUCOIN_FUTURES_KLINE_LIMIT;
    vPath := '/api/v1/kline/query';
    vParams := 'symbol=' + vMarket.NativeSymbol + '&granularity=' +
      IntToStr(sgcTraderKucoinGranularity(aInterval));
  end
  else
  begin
    vLimit := CS_SGCTRADER_KUCOIN_SPOT_KLINE_LIMIT;
    vPath := '/api/v1/market/candles';
    vParams := 'symbol=' + vMarket.NativeSymbol + '&type=' +
      sgcTraderKucoinIntervalName(aInterval, False);
  end;
  if vLimit > aRemaining then
    vLimit := aRemaining;
  // ... no end: the newest page of the venue (spot 100, futures 200 rows)
  if aEndTime > 0 then
  begin
    if vMarket.Futures then
      vParams := vParams + '&from=' + IntToStr(aEndTime - vLimit * vStepMs) +
        '&to=' + IntToStr(aEndTime)
    else
      vParams := vParams + '&startAt=' +
        IntToStr((aEndTime - vLimit * vStepMs) div 1000) + '&endAt=' +
        IntToStr(aEndTime div 1000);
  end;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vCandles: TArray<TsgcTraderCandle>;
      vFirst: Integer;
    begin
      vCandles := sgcTraderKucoinParseCandles(DoFetch(aClient,
        'GET ' + vPath + '?' + vParams, vMarket.Futures, vPath, vParams),
        vMarket, aInterval, Clock.ServerNow);
      // ... the newest aRemaining up to aEndTime
      while (aEndTime > 0) and (Length(vCandles) > 0) and
        (vCandles[High(vCandles)].OpenTime > aEndTime) do
        SetLength(vCandles, Length(vCandles) - 1);
      vFirst := Length(vCandles) - aRemaining;
      if vFirst > 0 then
        vCandles := Copy(vCandles, vFirst, aRemaining);
      if Length(vCandles) = 0 then
        Exit;
      PostCommand(procedure
        begin
          ApplyCandleHistory(vSymbol, aInterval, vCandles);
        end);
      // ... more wanted: the page that ends before the oldest candle
      if (aRemaining > Length(vCandles)) and
        (aPage < CS_SGCTRADER_KUCOIN_MAX_CANDLE_PAGES) then
        DoCandlePage(vSymbol, vMarket, aInterval, vCandles[0].OpenTime - 1,
          aRemaining - Length(vCandles), aPage + 1);
    end, DoRestError('Candles', aSymbol)));
end;

{ --- private half --- }

procedure TsgcTraderBroker_Kucoin.SetCredentials(const aApiKey, aApiSecret,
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

function TsgcTraderBroker_Kucoin.SupportedOrderKinds: TsgcTraderOrderKinds;
begin
  // ... the stop kinds are futures only: a spot stop is refused when sent
  Result := [tokMarket, tokLimit, tokLimitMaker, tokStopMarket, tokStopLimit,
    tokTakeProfitMarket, tokTakeProfitLimit];
end;

function TsgcTraderBroker_Kucoin.DoFetchSigned(aClient: TObject;
const aKey: string; aFutures: Boolean;
const aCall: TFunc<TsgcHTTP_API_Kucoin, string>): string;
var
  vFutures: Boolean;
  vCall: TFunc<TsgcHTTP_API_Kucoin, string>;
  vCode, vMsg: string;
begin
  vFutures := aFutures;
  vCall := aCall;
  Result := FetchRest(aClient, aKey, function(aRestClient: TObject): string
    var
      vApi: TsgcHTTP_API_Kucoin;
    begin
      if vFutures then
        vApi := TsgcTraderKucoinRest(aRestClient).FFutures
      else
        vApi := TsgcTraderKucoinRest(aRestClient).FSpot;
      FCredLock.Enter;
      try
        vApi.KucoinOptions.ApiKey := FApiKey;
        vApi.KucoinOptions.ApiSecret := FApiSecret;
        vApi.KucoinOptions.ApiPassphrase := FPassphrase;
        vApi.KucoinOptions.ApiVersion := CS_SGCTRADER_KUCOIN_API_KEY_VERSION;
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
  // ... a refusal is HTTP 200 with a code other than 200000
  if sgcTraderKucoinParseError(Result, vCode, vMsg) then
    raise EsgcTraderKucoinVenue.Create(vCode, vMsg);
end;

function TsgcTraderBroker_Kucoin.DoFetchPrivate(aClient: TObject;
const aKey: string; aFutures: Boolean; const aMethod, aPathQuery,
  aBody: string): string;
var
  vMethod, vPath, vBody: string;
begin
  vMethod := aMethod;
  vPath := aPathQuery;
  vBody := aBody;
  Result := DoFetchSigned(aClient, aKey, aFutures,
    function(aApi: TsgcHTTP_API_Kucoin): string
    begin
      if aApi is TsgcTraderKucoinFuturesRest then
        Result := TsgcTraderKucoinFuturesRest(aApi).SendPrivate(vMethod,
          vPath, vBody)
      else
        Result := TsgcTraderKucoinSpotRest(aApi).SendPrivate(vMethod,
          vPath, vBody);
    end);
end;

function TsgcTraderBroker_Kucoin.DoVenueError(E: Exception;
out aCode, aMsg: string): Boolean;
begin
  aCode := '';
  aMsg := '';
  if E is EsgcTraderKucoinVenue then
  begin
    aCode := EsgcTraderKucoinVenue(E).Code;
    aMsg := EsgcTraderKucoinVenue(E).Msg;
    Result := True;
  end
  else
    Result := (E is EsgcTraderBrokerHttp) and
      sgcTraderKucoinParseError(EsgcTraderBrokerHttp(E).Body, aCode, aMsg);
end;

function TsgcTraderBroker_Kucoin.DoIsDefinite(E: Exception): Boolean;
var
  vStatus: Integer;
begin
  if E is EsgcTraderBrokerHttp then
  begin
    vStatus := EsgcTraderBrokerHttp(E).Status;
    Result := (vStatus >= 400) and (vStatus < 500);
  end
  else
    // ... a code answer, a rate limit wait that timed out, a stopped broker
    Result := E is EsgcTraderBroker;
end;

procedure TsgcTraderBroker_Kucoin.DoPenalize(E: Exception);
var
  vCode, vMsg: string;
begin
  if E is EsgcTraderBrokerHttp then
    PenalizeHttp(EsgcTraderBrokerHttp(E).Status, EsgcTraderBrokerHttp(E)
      .RetryAfterMs)
  else if DoVenueError(E, vCode, vMsg) and (vCode = '429000') then
    PenalizeHttp(429, 0);
end;

function TsgcTraderBroker_Kucoin.DoErrorText(E: Exception): string;
var
  vCode, vMsg: string;
begin
  if E is EsgcTraderBrokerHttp then
  begin
    Result := 'HTTP ' + IntToStr(EsgcTraderBrokerHttp(E).Status);
    if DoVenueError(E, vCode, vMsg) then
      Result := Result + ' ' + vCode + ' ' + vMsg;
  end
  else
    Result := E.Message;
end;

procedure TsgcTraderBroker_Kucoin.DoOrderError(const aClientOrderId,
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

function TsgcTraderBroker_Kucoin.DoMapRow(const aRow: TsgcTraderKucoinOrder;
aFutures: Boolean; out aOrder: TsgcTraderOrder;
out aFill: TsgcTraderFill): Boolean;
var
  vInstrument: TsgcTraderInstrument;
  vMarket: TsgcTraderKucoinMarket;
  vKind: TsgcTraderMarketKind;
  vNative: string;
begin
  aOrder := aRow.Order;
  aFill := aRow.Fill;
  vNative := aRow.Order.Symbol;
  if vNative = '' then
    vNative := aRow.Fill.Symbol;
  if aFutures then
    vKind := tmkLinearPerp
  else
    vKind := tmkSpot;
  // ... Instruments is safe on any thread: REST workers map their rows
  Result := Instruments.TryGetByNative(BrokerId, vKind, vNative, vInstrument)
    and vMarket.Init(vInstrument);
  if not Result then
    Exit;
  aOrder.Symbol := vMarket.Symbol;
  aFill.Symbol := vMarket.Symbol;
  if aFutures then
  begin
    aOrder.Qty := vMarket.ContractsToBase(aRow.Lots);
    aOrder.FilledQty := vMarket.ContractsToBase(aRow.FilledLots);
    aFill.Qty := vMarket.ContractsToBase(aRow.MatchLots);
  end;
end;

function TsgcTraderBroker_Kucoin.DoMapPosition
  (const aRow: TsgcTraderKucoinPosition;
out aPosition: TsgcTraderPosition): Boolean;
var
  vInstrument: TsgcTraderInstrument;
  vMarket: TsgcTraderKucoinMarket;
begin
  aPosition := aRow.Position;
  Result := Instruments.TryGetByNative(BrokerId, tmkLinearPerp,
    aRow.Position.Symbol, vInstrument) and vMarket.Init(vInstrument);
  if not Result then
    Exit;
  aPosition.Symbol := vMarket.Symbol;
  // ... currentQty is signed: short positions are negative
  aPosition.Qty := vMarket.ContractsToBase(aRow.Contracts);
end;

function TsgcTraderBroker_Kucoin.DoMarginModeText(const aSymbol
  : string): string;
var
  vMode: TsgcTraderMarginMode;
  vPosition: TsgcTraderPosition;
  vKnown: Boolean;
begin
  vKnown := FMarginModes.TryGetValue(aSymbol, vMode);
  if not vKnown then
    for vPosition in Positions do
      if vPosition.Symbol = aSymbol then
      begin
        vMode := vPosition.MarginMode;
        vKnown := True;
      end;
  if not vKnown then
    Result := ''
  else if vMode = tmmCross then
    Result := 'CROSS'
  else
    Result := 'ISOLATED';
end;

function TsgcTraderBroker_Kucoin.DoLeverageOf(const aSymbol: string): Integer;
var
  vPosition: TsgcTraderPosition;
begin
  if FLeverage.TryGetValue(aSymbol, Result) then
    Exit;
  Result := 1;
  for vPosition in Positions do
    if (vPosition.Symbol = aSymbol) and (vPosition.Leverage > 0) then
      Result := vPosition.Leverage;
end;

procedure TsgcTraderBroker_Kucoin.DoSubscribePrivate
  (aEndpoint: TsgcTraderKucoinEndpoint);
begin
  // ... one ack per topic; the component keeps no topics (Resubscribe
  // ... False), so every welcome subscribes again
  if aEndpoint = kepSpotPrivate then
    FPendingAcks[aEndpoint] := 2
  else
    FPendingAcks[aEndpoint] := 3;
  if Offline or (FSinks[aEndpoint] = nil) then
    Exit;
  try
    if aEndpoint = kepSpotPrivate then
    begin
      TsgcWS_API_Kucoin(FSinks[aEndpoint].FWS).SubscribeTradeOrdersV2(True);
      TsgcWS_API_Kucoin(FSinks[aEndpoint].FWS).SubscribeAccountBalance(True);
    end
    else
    begin
      TsgcWS_API_Kucoin_Futures(FSinks[aEndpoint].FWS)
        .SubscribeTradeOrders(True);
      TsgcWS_API_Kucoin_Futures(FSinks[aEndpoint].FWS)
        .SubscribeAccountBalance(True);
      TsgcWS_API_Kucoin_Futures(FSinks[aEndpoint].FWS)
        .SubscribePositionAll(True);
    end;
  except
    on E: Exception do
      ReportMessage(bekError, '', 'KuCoin ' + CS_ENDPOINT_NAME[aEndpoint] +
        ' subscribe: ' + E.Message);
  end;
end;

procedure TsgcTraderBroker_Kucoin.DoCheckPrivateReady;
begin
  if FPrivateReady or not FWelcome[kepSpotPrivate] or
    not FWelcome[kepFuturesPrivate] or (FPendingAcks[kepSpotPrivate] > 0) or
    (FPendingAcks[kepFuturesPrivate] > 0) then
    Exit;
  // ... both private bullet tokens were accepted and every topic confirmed:
  // ... starts the reconcile
  FPrivateReady := True;
  NotifyAuthenticated;
  NotifyPrivateReady;
end;

procedure TsgcTraderBroker_Kucoin.DoHandlePrivateConn
  (aEndpoint: TsgcTraderKucoinEndpoint; const aRaw: string);
var
  vText: string;
begin
  if aRaw = CS_SGCTRADER_KUCOIN_CONN_UP then
  begin
    FUp[aEndpoint] := True;
    FWelcome[aEndpoint] := False;
    FPendingAcks[aEndpoint] := 0;
    if FUp[kepSpotPrivate] and FUp[kepFuturesPrivate] and not FPrivateConnected
    then
    begin
      FPrivateConnected := True;
      NotifyPrivateConnected;
    end;
  end
  else if aRaw = CS_SGCTRADER_KUCOIN_CONN_DOWN then
  begin
    FUp[aEndpoint] := False;
    FWelcome[aEndpoint] := False;
    FPendingAcks[aEndpoint] := 0;
    if FPrivateConnected or FPrivateReady then
    begin
      FPrivateConnected := False;
      FPrivateReady := False;
      NotifyPrivateDisconnected;
    end;
    ReportMessage(bekInfo, '', 'KuCoin ' + CS_ENDPOINT_NAME[aEndpoint] +
      ' stream down');
  end
  else if StartsStr(CS_SGCTRADER_KUCOIN_CONN_CLOSED, aRaw) then
    sgcTraderLog.Info('KuCoin', CS_ENDPOINT_NAME[aEndpoint] +
      ': the venue closed the connection, ' + Copy(aRaw,
      Length(CS_SGCTRADER_KUCOIN_CONN_CLOSED) + 1, MaxInt))
  else if StartsStr(CS_SGCTRADER_KUCOIN_CONN_ERROR, aRaw) then
  begin
    vText := Copy(aRaw, Length(CS_SGCTRADER_KUCOIN_CONN_ERROR) + 1, MaxInt);
    // ... 400001 to 400007: the private bullet token was refused (key,
    // ... passphrase, signature, timestamp, IP whitelist, permission)
    if not FWelcome[aEndpoint] and TRegEx.IsMatch(vText, '\b40000[1-7]\b') then
      NotifyAuthFailed('KuCoin ' + CS_ENDPOINT_NAME[aEndpoint] +
        ' refused the key: ' + vText)
    else
      ReportMessage(bekError, '', 'KuCoin ' + CS_ENDPOINT_NAME[aEndpoint] +
        ': ' + vText);
  end;
end;

procedure TsgcTraderBroker_Kucoin.DoHandlePrivate
  (aEndpoint: TsgcTraderKucoinEndpoint; const aRaw: string);
var
  vRoute: TsgcTraderKucoinRoute;
  vBalance: TsgcTraderBalance;
  vRow: TsgcTraderKucoinPosition;
  vPosition: TsgcTraderPosition;
begin
  if not sgcTraderKucoinRoute(aRaw, vRoute) then
  begin
    ReportMessage(bekError, '', 'KuCoin private: malformed message');
    Exit;
  end;
  case vRoute.Event of
    keWelcome:
      begin
        FWelcome[aEndpoint] := True;
        DoSubscribePrivate(aEndpoint);
      end;
    keAck:
      begin
        if FPendingAcks[aEndpoint] > 0 then
          Dec(FPendingAcks[aEndpoint]);
        DoCheckPrivateReady;
      end;
    keError:
      ReportMessage(bekError, '', 'KuCoin ' + CS_ENDPOINT_NAME[aEndpoint] +
        ': ' + aRaw);
    keOrder:
      DoHandleOrderPush(aEndpoint = kepFuturesPrivate, aRaw);
    keBalance:
      if sgcTraderKucoinWSParseBalance(aRaw, vBalance) then
        ApplyBalance(vBalance);
    keWallet:
      if sgcTraderKucoinWSParseWallet(aRaw, vBalance) then
        ApplyBalance(vBalance);
    kePosition:
      if sgcTraderKucoinWSParsePosition(aRaw, vRow) then
      begin
        if (vRow.PositionSide <> '') and not SameText(vRow.PositionSide, 'BOTH')
        then
        begin
          // ... hedge mode is not supported (the reconcile reports it)
          if vRow.Contracts <> 0 then
            ReportMessage(bekError, '', 'KuCoin hedge mode position ignored: ' +
              vRow.Position.Symbol + ' ' + vRow.PositionSide);
        end
        else if DoMapPosition(vRow, vPosition) then
          ApplyPosition(vPosition);
      end;
  end;
end;

procedure TsgcTraderBroker_Kucoin.DoHandleOrderPush(aFutures: Boolean;
const aRaw: string);
var
  vRow: TsgcTraderKucoinOrder;
  vOrder: TsgcTraderOrder;
  vFill: TsgcTraderFill;
  vOld: string;
begin
  if not sgcTraderKucoinWSParseOrder(aRaw, vRow) then
  begin
    ReportMessage(bekError, '', 'KuCoin private: order not parsed');
    Exit;
  end;
  // ... a spot modify cancels the order and places a new one with the same
  // ... client id: the cancel of the replaced order id is not the end of
  // ... the order
  if FAmending.TryGetValue(vRow.Order.ClientOrderId, vOld) then
  begin
    if (vRow.Order.ExchangeOrderId = vOld) and (vRow.Order.Status = tosCanceled)
    then
    begin
      sgcTraderLog.Info('KuCoin', 'modify ' + vRow.Order.ClientOrderId +
        ': the replaced order ' + vOld + ' is canceled');
      Exit;
    end;
    if vRow.Order.ExchangeOrderId <> vOld then
      FAmending.Remove(vRow.Order.ClientOrderId);
  end;
  if not DoMapRow(vRow, aFutures, vOrder, vFill) then
    Exit;
  ApplyOrderUpdate(vOrder);
  // ... the push has no fee: the fill is read from the fills endpoint
  if vRow.IsMatch and (vFill.TradeId <> '') then
    DoLoadFill(vFill, aFutures, vRow.Order.Symbol);
end;

procedure TsgcTraderBroker_Kucoin.DoLoadFill(const aFill: TsgcTraderFill;
aFutures: Boolean; const aNativeSymbol: string);
var
  vFill: TsgcTraderFill;
  vFutures: Boolean;
  vPath: string;
begin
  vFill := aFill;
  vFutures := aFutures;
  if aFutures then
    vPath := '/api/v1/fills?orderId=' + aFill.ExchangeOrderId
  else
    vPath := '/api/v1/hf/fills?orderId=' + aFill.ExchangeOrderId + '&symbol=' +
      aNativeSymbol;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vRows: TArray<TsgcTraderKucoinOrder>;
      vOrder: TsgcTraderOrder;
      vRest: TsgcTraderFill;
      vFound: Boolean;
      i: Integer;
    begin
      vRows := sgcTraderKucoinParseFills(DoFetchPrivate(aClient, 'GET ' + vPath,
        vFutures, 'GET', vPath, ''), vFutures);
      vFound := False;
      for i := 0 to High(vRows) do
        if (vRows[i].Fill.TradeId = vFill.TradeId) and DoMapRow(vRows[i],
          vFutures, vOrder, vRest) then
        begin
          vFill.Fee := vRest.Fee;
          vFill.FeeAsset := vRest.FeeAsset;
          vFill.Time := vRest.Time;
          vFound := True;
          Break;
        end;
      PostCommand(procedure
        begin
          if not vFound then
            ReportMessage(bekInfo, vFill.Symbol, 'KuCoin trade ' + vFill.TradeId
              + ': not listed in the fills yet, kept without fee');
          DoApplyFillOnce(vFill);
        end);
    end, procedure(E: Exception)
    var
      vReason: string;
    begin
      DoPenalize(E);
      vReason := DoErrorText(E);
      PostCommand(procedure
        begin
          ReportMessage(bekInfo, vFill.Symbol, 'KuCoin trade ' + vFill.TradeId +
            ': fee not read (' + vReason + '), kept without fee');
          DoApplyFillOnce(vFill);
        end);
    end));
end;

procedure TsgcTraderBroker_Kucoin.DoApplyFillOnce(const aFill: TsgcTraderFill);
var
  vSum: TsgcTraderDecimal;
begin
  // ... engine thread: a trade is applied once, from the push or a page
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

procedure TsgcTraderBroker_Kucoin.DoCheckFills(const aOrder: TsgcTraderOrder);
var
  vSum: TsgcTraderDecimal;
begin
  // ... the filled quantity of the order (reconcile or query by client id)
  // ... is larger than the sum of the fills already applied: fills made
  // ... while a private stream was down are read over REST
  if (aOrder.ExchangeOrderId = '') or (aOrder.FilledQty.Sign <= 0) then
    Exit;
  if not FFillQty.TryGetValue(aOrder.ExchangeOrderId, vSum) then
    vSum := TsgcTraderDecimal.Zero;
  if aOrder.FilledQty > vSum then
    DoFetchFills(aOrder);
end;

procedure TsgcTraderBroker_Kucoin.DoFetchFills(const aOrder: TsgcTraderOrder);
var
  vInstrument: TsgcTraderInstrument;
  vFutures: Boolean;
  vCid, vSymbol, vBase: string;
begin
  if not Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) then
    Exit;
  vFutures := vInstrument.Kind <> tmkSpot;
  vCid := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  // ... every page of the fills of the order: spot pages back with lastId,
  // ... futures with currentPage
  if vFutures then
    vBase := '/api/v1/fills?orderId=' + aOrder.ExchangeOrderId + '&pageSize=' +
      IntToStr(CS_SGCTRADER_KUCOIN_FUTURES_FILLS_LIMIT)
  else
    vBase := '/api/v1/hf/fills?orderId=' + aOrder.ExchangeOrderId + '&symbol=' +
      vInstrument.NativeSymbol + '&limit=' +
      IntToStr(CS_SGCTRADER_KUCOIN_SPOT_FILLS_LIMIT);
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vRows, vAll: TArray<TsgcTraderKucoinOrder>;
      vPath, vBody, vNext: string;
      vLimit, vPages: Integer;
    begin
      vAll := nil;
      vPath := vBase;
      vNext := '';
      vPages := 0;
      if vFutures then
        vLimit := CS_SGCTRADER_KUCOIN_FUTURES_FILLS_LIMIT
      else
        vLimit := CS_SGCTRADER_KUCOIN_SPOT_FILLS_LIMIT;
      repeat
        vBody := DoFetchPrivate(aClient, 'GET ' + vPath, vFutures, 'GET',
          vPath, '');
        vRows := sgcTraderKucoinParseFills(vBody, vFutures);
        vAll := vAll + vRows;
        Inc(vPages);
        vNext := sgcTraderKucoinParseFillsNext(vBody, vFutures,
          Length(vRows), vLimit);
        if vNext = '' then
          Break;
        if vFutures then
          vPath := vBase + '&currentPage=' + vNext
        else
          vPath := vBase + '&lastId=' + vNext;
      until vPages >= CS_SGCTRADER_KUCOIN_MAX_FILL_PAGES;
      if vNext <> '' then
        raise EsgcTraderBroker.Create('too many fill pages');
      PostCommand(procedure
        var
          vOrder: TsgcTraderOrder;
          vFill: TsgcTraderFill;
          j: Integer;
        begin
          for j := 0 to High(vAll) do
            if DoMapRow(vAll[j], vFutures, vOrder, vFill) then
            begin
              vFill.ClientOrderId := vCid;
              DoApplyFillOnce(vFill);
            end;
        end);
    end, DoRestError('Fills', vSymbol)));
end;

procedure TsgcTraderBroker_Kucoin.DoLoadFees;
var
  vNatives: TList<string>;
  vEntry: TStreamEntry;
  vInstrument: TsgcTraderInstrument;
  vGroup: string;
  i: Integer;
begin
  // the account rates of the subscribed spot symbols (GET
  // /api/v1/trade-fees, 10 per request); futures keep the rates of the
  // contract list: the library has no futures fee call
  vNatives := TList<string>.Create;
  try
    for vEntry in FStreams.Values do
      if (vEntry.Endpoint = kepSpot) and Instruments.TryGet(BrokerId,
        vEntry.Symbol, vInstrument) and
        not vNatives.Contains(vInstrument.NativeSymbol) then
        vNatives.Add(vInstrument.NativeSymbol);
    vNatives.Sort;
    i := 0;
    while i < vNatives.Count do
    begin
      vGroup := '';
      while (i < vNatives.Count) and
        (Length(vGroup.Split([','])) < CS_SGCTRADER_KUCOIN_FEE_SYMBOLS) do
      begin
        if vGroup <> '' then
          vGroup := vGroup + ',';
        vGroup := vGroup + vNatives[i];
        Inc(i);
      end;
      EnqueueRest(TsgcTraderRestJob.Create([DoWeight],
        procedure(aClient: TObject)
        var
          vPath: string;
          vFees: TArray<TsgcTraderKucoinFee>;
        begin
          vPath := '/api/v1/trade-fees?symbols=' + vGroup;
          vFees := sgcTraderKucoinParseFees(DoFetchPrivate(aClient,
            'GET ' + vPath, False, 'GET', vPath, ''));
          PostCommand(procedure
            var
              vFee: TsgcTraderKucoinFee;
              vSpot: TsgcTraderInstrument;
            begin
              for vFee in vFees do
                if Instruments.TryGetByNative(BrokerId, tmkSpot,
                  vFee.NativeSymbol, vSpot) then
                begin
                  sgcTraderSetFees(vSpot, vFee.Maker, vFee.Taker, False);
                  Instruments.AddOrUpdate(vSpot);
                end;
            end);
        end, DoRestError('Fees', '')));
    end;
  finally
    vNatives.Free;
  end;
end;

procedure TsgcTraderBroker_Kucoin.DoReconcile(aGeneration: Integer);
begin
  EnqueueRest(TsgcTraderRestJob.Create
    ([TsgcTraderRateCost.Create(CS_SGCTRADER_KUCOIN_BUCKET_REST, 6)],
    procedure(aClient: TObject)
    var
      vRows: TArray<TsgcTraderKucoinOrder>;
      vPositionRows: TArray<TsgcTraderKucoinPosition>;
      vSymbols: TArray<string>;
      vOrders: TArray<TsgcTraderOrder>;
      vPositions: TArray<TsgcTraderPosition>;
      vBalances: TArray<TsgcTraderBalance>;
      vOrder: TsgcTraderOrder;
      vFill: TsgcTraderFill;
      vPosition: TsgcTraderPosition;
      vHedge: Boolean;
      vPath: string;
      i, j: Integer;
    begin
      vOrders := nil;
      vPositions := nil;
      // ... one way mode only: hedge mode refuses the futures orders
      vHedge := sgcTraderKucoinParsePositionMode(DoFetchPrivate(aClient,
        'GET /api/v2/position/getPositionMode', True, 'GET',
        '/api/v2/position/getPositionMode', ''));
      // ... spot HF open orders are listed per symbol
      vSymbols := sgcTraderKucoinParseActiveSymbols(DoFetchPrivate(aClient,
        'GET /api/v1/hf/orders/active/symbols', False, 'GET',
        '/api/v1/hf/orders/active/symbols', ''));
      for i := 0 to High(vSymbols) do
      begin
        vPath := '/api/v1/hf/orders/active?symbol=' + vSymbols[i];
        vRows := sgcTraderKucoinParseOrders(DoFetchPrivate(aClient,
          'GET ' + vPath, False, 'GET', vPath, ''), False);
        for j := 0 to High(vRows) do
          if DoMapRow(vRows[j], False, vOrder, vFill) then
            vOrders := vOrders + [vOrder];
      end;
      vPath := '/api/v1/orders?status=active&pageSize=1000';
      vRows := sgcTraderKucoinParseOrders(DoFetchPrivate(aClient,
        'GET ' + vPath, True, 'GET', vPath, ''), True);
      for j := 0 to High(vRows) do
        if DoMapRow(vRows[j], True, vOrder, vFill) then
          vOrders := vOrders + [vOrder];
      // ... untriggered futures stops are not in the active list:
      // ... https://www.kucoin.com/docs-new/rest/futures-trading/orders/
      // ... get-stop-order-list.md (one page of at most 1000)
      vPath := '/api/v1/stopOrders?pageSize=1000';
      vRows := sgcTraderKucoinParseOrders(DoFetchPrivate(aClient,
        'GET ' + vPath, True, 'GET', vPath, ''), True);
      for j := 0 to High(vRows) do
        if DoMapRow(vRows[j], True, vOrder, vFill) then
          vOrders := vOrders + [vOrder];
      vPositionRows := sgcTraderKucoinParsePositions(DoFetchPrivate(aClient,
        'GET /api/v1/positions', True, 'GET', '/api/v1/positions', ''));
      for j := 0 to High(vPositionRows) do
      begin
        if (vPositionRows[j].PositionSide <> '') and
          not SameText(vPositionRows[j].PositionSide, 'BOTH') then
        begin
          vHedge := True;
          Continue;
        end;
        if (vPositionRows[j].Contracts <> 0) and DoMapPosition(vPositionRows[j],
          vPosition) then
          vPositions := vPositions + [vPosition];
      end;
      vBalances := sgcTraderKucoinParseAccounts(DoFetchPrivate(aClient,
        'GET /api/v1/accounts?type=trade', False, 'GET',
        '/api/v1/accounts?type=trade', '')) +
        [sgcTraderKucoinParseAccountOverview(DoFetchPrivate(aClient,
        'GET /api/v1/account-overview?currency=USDT', True, 'GET',
        '/api/v1/account-overview?currency=USDT', ''))];
      PostCommand(procedure
        var
          k: Integer;
        begin
          if vHedge and not FHedgeMode then
            ReportMessage(bekError, '', 'KuCoin: the futures account is in ' +
              'hedge mode. sgcTrader trades one way positions only, so ' +
              'futures orders are refused until the account is switched to ' +
              'one way mode in KuCoin (the mode is never switched here)');
          FHedgeMode := vHedge;
          CompleteReconcile(aGeneration, True, vOrders, vPositions, vBalances);
          // ... fills made while a private stream was down
          for k := 0 to High(vOrders) do
            DoCheckFills(vOrders[k]);
          DoLoadFees;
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

procedure TsgcTraderBroker_Kucoin.DoSendOrder(const aOrder: TsgcTraderOrder);
var
  vInstrument: TsgcTraderInstrument;
  vId, vSymbol, vPath, vKey, vBody: string;
  vFutures: Boolean;
  vLots: Int64;
begin
  if not Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aOrder.Symbol);
  vFutures := vInstrument.Kind <> tmkSpot;
  // ... raises for an order the venue cannot place: the base rejects it
  if vFutures then
  begin
    if FHedgeMode then
      raise EsgcTraderBroker.Create('KuCoin futures account in hedge mode: ' +
        'switch it to one way mode in KuCoin');
    if not aOrder.Qty.TryToTicks(vInstrument.ContractSize, vLots) then
      raise EsgcTraderBroker.Create('KuCoin: the quantity is not a whole ' +
        'number of contracts of ' + vInstrument.ContractSize.ToString);
    vBody := sgcTraderKucoinFuturesOrderBody(aOrder, vInstrument.NativeSymbol,
      vLots, DoMarginModeText(aOrder.Symbol), DoLeverageOf(aOrder.Symbol));
    vPath := '/api/v1/orders';
  end
  else
  begin
    vBody := sgcTraderKucoinSpotOrderBody(aOrder, vInstrument.NativeSymbol);
    vPath := '/api/v1/hf/orders';
  end;
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  vKey := 'POST ' + vPath + '?clientOid=' + vId;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vOrderId, vClientOid: string;
      vTime: Int64;
    begin
      if not sgcTraderKucoinParseOrderAck(DoFetchPrivate(aClient, vKey,
        vFutures, 'POST', vPath, vBody), vOrderId, vClientOid) then
        raise EsgcTraderBroker.Create('the order answer has no order id');
      vTime := Clock.ServerNow;
      // ... the order stream reports the status and the fills
      PostCommand(procedure
        begin
          ApplyOrderAck(vId, vOrderId, vTime);
        end);
    end, procedure(E: Exception)
    begin
      DoOrderError(vId, vSymbol, E);
    end));
end;

function TsgcTraderBroker_Kucoin.DoCanAmend(const aOrder
  : TsgcTraderOrder): Boolean;
var
  vInstrument: TsgcTraderInstrument;
begin
  // ... the Classic futures API has no amend: cancel and replace
  Result := inherited DoCanAmend(aOrder);
  if Result and Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) then
    Result := vInstrument.Kind = tmkSpot;
end;

procedure TsgcTraderBroker_Kucoin.DoSendAmend(const aOrder: TsgcTraderOrder;
const aNewPrice, aNewQty: TsgcTraderDecimal);
var
  vInstrument: TsgcTraderInstrument;
  vId, vSymbol, vNative, vKey, vPrice, vSize: string;
  vNewPrice, vNewQty: TsgcTraderDecimal;
begin
  if not Instruments.TryGet(BrokerId, aOrder.Symbol, vInstrument) then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aOrder.Symbol);
  vId := aOrder.ClientOrderId;
  vSymbol := aOrder.Symbol;
  vNative := vInstrument.NativeSymbol;
  vNewPrice := aNewPrice;
  vNewQty := aNewQty;
  vPrice := '';
  vSize := '';
  if (aNewPrice.Sign > 0) and (aNewPrice <> aOrder.Price) then
    vPrice := aNewPrice.ToString;
  if (aNewQty.Sign > 0) and (aNewQty <> aOrder.Qty) then
    vSize := aNewQty.ToString;
  if (vPrice = '') and (vSize = '') then
    raise EsgcTraderBroker.Create('Amend ' + vId + ': nothing to change');
  // ... the cancel push of the replaced order id is dropped
  FAmending.AddOrSetValue(vId, aOrder.ExchangeOrderId);
  vKey := 'POST /api/v1/hf/orders/alter?clientOid=' + vId;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vOrderId, vClientOid: string;
    begin
      if not sgcTraderKucoinParseOrderAck(DoFetchSigned(aClient, vKey, False,
        function(aApi: TsgcHTTP_API_Kucoin): string
        begin
          Result := TsgcHTTP_API_Kucoin_Rest(aApi).ModifyHFOrder('', vNative,
            vPrice, vSize, vId);
        end), vOrderId, vClientOid) then
        raise EsgcTraderBroker.Create('the modify answer has no new order id');
      PostCommand(procedure
        begin
          if (vClientOid <> '') and (vClientOid <> vId) then
            ReportMessage(bekError, vSymbol,
              'Amend ' + vId + ': KuCoin answered the client id ' + vClientOid);
          DoAmended(vId, vOrderId, vNewPrice, vNewQty);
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
          if not vDefinite then
          begin
            ReportMessage(bekInfo, vSymbol,
              'Amend ' + vId + ': status unknown (' + vReason +
              '), the order stream or the next query reports it');
            Exit;
          end;
          FAmending.Remove(vId);
          ReportMessage(bekError, vSymbol, 'Amend ' + vId + ': ' + vReason);
        end);
    end));
end;

procedure TsgcTraderBroker_Kucoin.DoAmended(const aClientOrderId,
  aNewOrderId: string; const aNewPrice, aNewQty: TsgcTraderDecimal);
var
  vOrder: TsgcTraderOrder;
begin
  if not Orders.TryGetByClientId(aClientOrderId, vOrder) then
    Exit;
  // ... the client id stays, the order id is a new one
  if aNewOrderId <> vOrder.ExchangeOrderId then
    ApplyOrderExchangeId(aClientOrderId, aNewOrderId);
  vOrder.ExchangeOrderId := aNewOrderId;
  if aNewPrice.Sign > 0 then
    vOrder.Price := aNewPrice;
  if aNewQty.Sign > 0 then
    vOrder.Qty := aNewQty;
  ApplyOrderUpdate(vOrder);
  ReportMessage(bekInfo, vOrder.Symbol, 'Amend ' + aClientOrderId +
    ': KuCoin replaced the order, new order id ' + aNewOrderId);
end;

procedure TsgcTraderBroker_Kucoin.DoSendCancel(const aOrder: TsgcTraderOrder);
var
  vInstrument: TsgcTraderInstrument;
  vId, vSymbol, vPath: string;
  vFutures: Boolean;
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
  vFutures := vInstrument.Kind <> tmkSpot;
  if vFutures then
    vPath := '/api/v1/orders/client-order/' + vId + '?symbol=' +
      vInstrument.NativeSymbol
  else
    vPath := '/api/v1/hf/orders/client-order/' + vId + '?symbol=' +
      vInstrument.NativeSymbol;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    begin
      // ... the order stream reports the cancel
      DoFetchPrivate(aClient, 'DELETE ' + vPath, vFutures, 'DELETE', vPath, '');
    end, procedure(E: Exception)
    var
      vCode, vMsg, vReason: string;
    begin
      DoPenalize(E);
      vReason := DoErrorText(E);
      if not DoIsDefinite(E) then
      begin
        ReportMessage(bekInfo, vSymbol, 'Cancel ' + vId + ': status unknown (' +
          vReason + '), it is queried after the order timeout');
        Exit;
      end;
      if DoVenueError(E, vCode, vMsg) and sgcTraderKucoinIsUnknownOrder(vCode,
        vMsg) then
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

function TsgcTraderBroker_Kucoin.DoSendCancelAll(const aSymbol: string;
const aOrders: TArray<TsgcTraderOrder>): Boolean;
var
  vGroups: TObjectDictionary<string, TList<string>>;
  vIds: TList<string>;
  vKey: string;
  vStops: Boolean;
  i: Integer;
begin
  // one cancel all per symbol of the reconciled open orders (spot DELETE
  // /api/v1/hf/orders, futures DELETE /api/v1/orders and, for untriggered
  // stops, /api/v1/stopOrders); the base moves aOrders to pending_cancel
  vGroups := TObjectDictionary < string, TList < string >>
    .Create([doOwnsValues]);
  try
    for i := 0 to High(aOrders) do
    begin
      vStops := aOrders[i].OrderType in [totStopMarket, totStopLimit,
        totTakeProfitMarket, totTakeProfitLimit];
      vKey := aOrders[i].Symbol + '|' + BoolToStr(vStops, True);
      if not vGroups.TryGetValue(vKey, vIds) then
      begin
        vIds := TList<string>.Create;
        vGroups.Add(vKey, vIds);
      end;
      vIds.Add(aOrders[i].ClientOrderId);
    end;
    for vKey in vGroups.Keys do
      DoCancelVenue(Copy(vKey, 1, Pos('|', vKey) - 1), vGroups[vKey].ToArray,
        EndsStr('|True', vKey));
  finally
    vGroups.Free;
  end;
  Result := True;
end;

procedure TsgcTraderBroker_Kucoin.DoCancelVenue(const aSymbol: string;
const aIds: TArray<string>; aStops: Boolean);
var
  vInstrument: TsgcTraderInstrument;
  vSym, vPath: string;
  vList: TArray<string>;
  vFutures: Boolean;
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
  vFutures := vInstrument.Kind <> tmkSpot;
  // ... paths of https://www.kucoin.com/docs-new/rest/ pages
  // ... spot-trading/orders/cancel-all-orders-by-symbol.md,
  // ... futures-trading/orders/cancel-all-stop-orders.md and
  // ... futures-trading/orders/cancel-all-orders.md (v3)
  if not vFutures then
    vPath := '/api/v1/hf/orders?symbol=' + vInstrument.NativeSymbol
  else if aStops then
    vPath := '/api/v1/stopOrders?symbol=' + vInstrument.NativeSymbol
  else
    vPath := '/api/v3/orders?symbol=' + vInstrument.NativeSymbol;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    begin
      DoFetchPrivate(aClient, 'DELETE ' + vPath, vFutures, 'DELETE', vPath, '');
      // ... the order stream reports every order, or the order timeout
      // ... queries it; a final status is never guessed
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

procedure TsgcTraderBroker_Kucoin.DoQueryOrder(const aOrder: TsgcTraderOrder);
begin
  DoQueryByClientId(aOrder, False);
end;

procedure TsgcTraderBroker_Kucoin.DoCancelUnknown(const aClientOrderId,
  aReason: string);
var
  vOrder: TsgcTraderOrder;
  vPosition: TsgcTraderPosition;
  vFlat: Boolean;
  vText: string;
begin
  // KuCoin does not know the order as open: it was filled or canceled
  // before the cancel arrived. The order is reconciled by client order id,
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
    sgcTraderLog.Warn('KuCoin', vText);
    ReportMessage(bekInfo, vOrder.Symbol, vText);
  end;
  // back to the open status without a message, the query sets the final one
  ApplyCancelReject(aClientOrderId, '');
  DoQueryByClientId(vOrder, True);
end;

procedure TsgcTraderBroker_Kucoin.DoCancelNotFound(const aClientOrderId,
  aSymbol: string);
var
  vOrder: TsgcTraderOrder;
begin
  // final so long ago that KuCoin no longer lists it
  if not Orders.TryGetByClientId(aClientOrderId, vOrder) or
    (vOrder.Status in [tosFilled, tosCanceled, tosRejected, tosExpired]) then
    Exit;
  vOrder.Status := tosCanceled;
  ApplyOrderUpdate(vOrder);
  ReportMessage(bekInfo, aSymbol, 'cancel: ' + aClientOrderId +
    ' already final (not found)');
end;

procedure TsgcTraderBroker_Kucoin.DoQueryByClientId(const aOrder
  : TsgcTraderOrder; aAfterCancel: Boolean);
var
  vAfter, vFutures: Boolean;
  vInstrument: TsgcTraderInstrument;
  vId, vSymbol, vPath: string;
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
  vFutures := vInstrument.Kind <> tmkSpot;
  if vFutures then
    vPath := '/api/v1/orders/byClientOid?clientOid=' + vId
  else
    vPath := '/api/v1/hf/orders/client-order/' + vId + '?symbol=' +
      vInstrument.NativeSymbol;
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    var
      vRow: TsgcTraderKucoinOrder;
      vOrder: TsgcTraderOrder;
      vFill: TsgcTraderFill;
      vFound: Boolean;
    begin
      vFound := False;
      try
        vFound := sgcTraderKucoinParseOrder(DoFetchPrivate(aClient,
          'GET ' + vPath, vFutures, 'GET', vPath, ''), vFutures, vRow) and
          DoMapRow(vRow, vFutures, vOrder, vFill);
      except
        // ... a code answer for an unknown order is a not found
        on E: EsgcTraderKucoinVenue do
        begin
          if not sgcTraderKucoinIsUnknownOrder(E.Code, E.Msg) then
            raise;
          vFound := False;
        end;
      end;
      PostCommand(procedure
        begin
          if not vFound then
          begin
            if vAfter then
              DoCancelNotFound(vId, vSymbol)
            else
              ApplyOrderNotFound(vId, 'Not found at KuCoin');
            Exit;
          end;
          ApplyOrderUpdate(vOrder);
          // ... fills the order made while a private stream was down
          DoCheckFills(vOrder);
          if vAfter and (vOrder.Status in [tosFilled, tosCanceled, tosRejected,
            tosExpired]) then
            ReportMessage(bekInfo, vSymbol, 'cancel: ' + vId +
              ' already final (' + sgcTraderEnumToStr(vOrder.Status) + ')');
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

procedure TsgcTraderBroker_Kucoin.DoUpdatePositions(const aSymbol: string;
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
    end;
end;

procedure TsgcTraderBroker_Kucoin.DoSetLeverage(const aSymbol: string;
aLeverage: Integer);
var
  vInstrument: TsgcTraderInstrument;
  vSymbol, vNative, vValue: string;
  vLeverage: Integer;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aSymbol);
  if vInstrument.Kind = tmkSpot then
    raise EsgcTraderBroker.Create('KuCoin leverage is set on futures');
  if (aLeverage < 1) or ((vInstrument.MaxLeverage > 0) and
    (aLeverage > vInstrument.MaxLeverage)) then
    raise EsgcTraderBroker.Create('Leverage ' + IntToStr(aLeverage) +
      ' is outside 1 to ' + IntToStr(vInstrument.MaxLeverage));
  FLeverage.AddOrSetValue(aSymbol, aLeverage);
  if DoMarginModeText(aSymbol) <> 'CROSS' then
  begin
    // ... isolated: the leverage is a field of every order
    ReportMessage(bekInfo, aSymbol, 'Leverage ' + IntToStr(aLeverage) +
      ' is used by the next isolated orders (KuCoin sets the isolated ' +
      'leverage per order)');
    Exit;
  end;
  vSymbol := aSymbol;
  vNative := vInstrument.NativeSymbol;
  vLeverage := aLeverage;
  vValue := IntToStr(aLeverage);
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    begin
      DoFetchSigned(aClient, 'POST /api/v2/changeCrossUserLeverage?symbol=' +
        vNative + '&leverage=' + vValue, True,
        function(aApi: TsgcHTTP_API_Kucoin): string
        begin
          Result := TsgcHTTP_API_Kucoin_Futures_Rest(aApi)
            .ModifyCrossMarginLeverage(vNative, vValue);
        end);
      PostCommand(procedure
        begin
          DoUpdatePositions(vSymbol, vLeverage, False, tmmCross);
          ReportMessage(bekInfo, vSymbol, 'Cross leverage set to ' + vValue);
        end);
    end, DoRestError('Set leverage', aSymbol)));
end;

procedure TsgcTraderBroker_Kucoin.DoSetMarginMode(const aSymbol: string;
aMode: TsgcTraderMarginMode);
var
  vInstrument: TsgcTraderInstrument;
  vSymbol, vNative, vText: string;
  vMode: TsgcTraderMarginMode;
begin
  if not Instruments.TryGet(BrokerId, aSymbol, vInstrument) then
    raise EsgcTraderBroker.Create('Unknown instrument ' + aSymbol);
  if vInstrument.Kind = tmkSpot then
    raise EsgcTraderBroker.Create('KuCoin margin mode applies to futures');
  vSymbol := aSymbol;
  vNative := vInstrument.NativeSymbol;
  vMode := aMode;
  if aMode = tmmCross then
    vText := 'CROSS'
  else
    vText := 'ISOLATED';
  EnqueueRest(TsgcTraderRestJob.Create([DoWeight], procedure(aClient: TObject)
    begin
      DoFetchSigned(aClient, 'POST /api/v2/position/changeMarginMode?symbol=' +
        vNative + '&marginMode=' + vText, True,
        function(aApi: TsgcHTTP_API_Kucoin): string
        begin
          Result := TsgcHTTP_API_Kucoin_Futures_Rest(aApi)
            .SwitchMarginMode(vNative, vText);
        end);
      PostCommand(procedure
        begin
          FMarginModes.AddOrSetValue(vSymbol, vMode);
          DoUpdatePositions(vSymbol, 0, True, vMode);
          ReportMessage(bekInfo, vSymbol, 'Margin mode set to ' + vText);
        end);
    end, DoRestError('Set margin mode', aSymbol)));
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

function TsgcTraderBroker_Kucoin.DoDropPublic: Boolean;
begin
  Result := True;
  // ... a replay has no socket: the down item its OnDisconnect pushes
  if Offline then
  begin
    DoSocketPush(CS_SGCTRADER_KUCOIN_CH_SPOT_CONN,
      CS_SGCTRADER_KUCOIN_CONN_DOWN);
    DoSocketPush(CS_SGCTRADER_KUCOIN_CH_FUTURES_CONN,
      CS_SGCTRADER_KUCOIN_CONN_DOWN);
    Exit;
  end;
  // ... the socket closes under the client and its WatchDog reconnects;
  // ... a connection already down is reconnecting
  if (FSinks[kepSpot] <> nil) and (FSinks[kepSpot].FClient <> nil) then
    DoDropConnection(FSinks[kepSpot].FClient);
  if (FSinks[kepFutures] <> nil) and (FSinks[kepFutures].FClient <> nil) then
    DoDropConnection(FSinks[kepFutures].FClient);
end;

function TsgcTraderBroker_Kucoin.DoPublicKeepAliveMs: Int64;
begin
  // ... a quiet book stays silent: the component pings every pingInterval
  // ... of the bullet answer (18 s), its pong reaches the engine
  Result := 20000;
end;

end.
