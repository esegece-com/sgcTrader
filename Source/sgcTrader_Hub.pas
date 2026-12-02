{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Hub;

{$I sgcVer.inc}
{ The hub between the brokers and the panels (no VCL, no sgcUI). It owns the
  broker instances, reference counts the market data subscriptions of the
  panels, keeps versioned snapshot stores, runs the trading commands through
  the risk checks and queues the notifications for the toasts.

  Threads
  - Owner thread (the UI): Create, Destroy, AddBroker, LoadFromSettings,
  Start and Stop. AddBroker and LoadFromSettings only before Start; Start
  runs once and Stop is final (Destroy calls it).
  - Pump (engine side, the only writer of the stores): the hub thread
  (aPumpThread True, the default) calls Pump when a broker signals
  OnEventsReady (set by Start, cleared by Stop) and at the latest every
  CS_SGCTRADER_HUB_PUMP_MS as a fallback.
  Pump drains the events of every broker, pulls the data of the changed
  subscriptions from the thread safe broker stores, publishes it into the
  snapshot slots (TsgcTraderSlot of sgcTrader_Bus), publishes the session
  status and the account of each broker and pushes the notifications. A
  snapshot is published only when its content changed, so its version only
  moves on a change. Data is copied once per published snapshot (the broker
  events are coalesced), never per inbound message. Tests create the hub
  with aPumpThread False and call Pump themselves.
  - Readers (any thread, usually the UI in FrameTick): the TryRead* methods
  copy the latest snapshot when its version is newer than the caller's (see
  TsgcTraderSlot.TryRead). No lock is held once they return.
  - Subscribe, Unsubscribe, RequestCandles and the commands: any thread,
  never blocking (the broker commands only queue).
  - Link groups (SetLinkSymbol, GetLink), the active broker (SetActiveBroker,
  ActiveBroker) and DrainNotices: UI thread only.

  Subscriptions: one handle per Subscribe call, counted per broker, symbol,
  stream and (stCandles) interval. The broker Subscribe runs on the first
  reference (at Start for the ones made before it), the broker Unsubscribe
  on the last. A store lives until the hub is freed, as the broker stores
  do; a store subscribed again is refreshed by the next Pump.

  Link groups: per TsgcTraderLinkColor (tlcNone has none) the current broker
  key and symbol plus a version that moves on every change. Panels poll it:
  in FrameTick a panel compares GetLink(LinkColor).Version with the version
  it applied last and, when it moved, unsubscribes and subscribes the new
  symbol. Polling was chosen over an event because the panels already run
  on the frame tick: no handler lists and no reentrancy.

  Commands: PlaceOrder, AmendOrder, CancelOrder, CancelAll, ClosePosition,
  SetLeverage and SetMarginMode answer at once with a TsgcTraderHubResult,
  accepted (with the client order id for orders) or refused with a reason:
  hrUnknownBroker; hrNotLive (the session is not Live or does not allow
  trading, with the session block reason); hrLocked (kill switch or
  risk.tradingLocked); hrUnknownSymbol; hrUnknownOrder (unknown or final);
  hrNoPosition; hrNoCapability; hrInvalid (leverage out of range); hrRisk (a
  risk block rule) and hrConfirm (fat finger or above the confirm notional:
  the UI asks the user and repeats the call with aConfirmed True). The pre
  trade check runs on the calling thread with a TsgcTraderRiskGuard per
  broker that copies the broker risk limits, so the guard of the broker on
  its engine worker (still the authority) sees every order once. Results
  arrive as order updates (account snapshot, notifications). KillSwitch is
  never refused for the session state: it locks the broker risk guard at
  once and cancels every open order. UnlockTrading undoes the lock of one
  broker: only while its session is Live and allows trading, and only after
  hrConfirm (the user confirms). An order type the instrument does not list
  in OrderKinds is refused with hrNoCapability.

  Reduce only cleanup (pump thread, DoCheckFlat): when the position of a
  broker and symbol goes flat, whatever made it flat (ClosePosition, a take
  profit or stop fill, a liquidation, an opposite order), the hub cancels
  the open reduce only orders of that broker and symbol, plain orders never.
  The cancel goes straight to the broker, so it also runs while trading is
  locked (it reduces risk; the lock stays). Only a transition from a non
  zero to a zero position seen while the session stays Live counts: the
  first look after Start, after the session left Live or after a reconnect
  reconcile is a baseline and cancels nothing. Orders already cancelling or
  final are skipped, so a broker that cancels them itself makes this a no op.

  Notifications (DrainNotices, UI thread, once per frame): fills, rejects
  (venue or engine risk), disconnects (Live lost), margin calls (broker info
  with "margin call" or "liquidat"), engine confirmations, errors and infos.
  Every kind except hnkError and hnkInfo is critical (never dropped).

  Settings (LoadFromSettings): brokers.count, brokers.p<n>.broker, .profile
  and .testnet (the Settings dialog) with the API keys from the Credential
  Manager; the risk.* limits, applied to every broker; paper.source, the
  adapter whose public market data the paper broker uses (default binance,
  empty: no paper broker), its state kept in <settings folder>\paper_<source>
  .json. Broker ids: binance (or binance_spot) and binance_usdm. Broker keys:
  "<broker>:<profile>" in lowercase, "paper:<source>" for the paper broker. }

interface

uses
  System.SysUtils, System.Classes, System.SyncObjs, System.Generics.Collections,
  System.IOUtils,
  // sgc
  sgcTrader_Decimal, sgcTrader_Types, sgcTrader_Instruments,
  sgcTrader_OrderBook, sgcTrader_Candles, sgcTrader_Orders, sgcTrader_Risk,
  sgcTrader_Clock, sgcTrader_Session, sgcTrader_Bus, sgcTrader_Settings,
  sgcTrader_Credentials, sgcTrader_Broker, sgcTrader_Broker_Paper,
  sgcTrader_Broker_Binance, sgcTrader_Broker_BinanceFutures,
  sgcTrader_Broker_OKX, sgcTrader_Broker_Bybit,
  sgcTrader_Broker_Coinbase, sgcTrader_Broker_Kucoin, sgcTrader_Broker_Kraken,
  sgcTrader_Broker_Gate,
  sgcTrader_Broker_Bitget,
  sgcTrader_Broker_KrakenFutures, sgcTrader_Broker_Deribit;

const
  CS_SGCTRADER_HUB_BOOK_DEPTH = 50;
  CS_SGCTRADER_HUB_TRADES = 100;
  CS_SGCTRADER_HUB_FILLS = 200;
  CS_SGCTRADER_HUB_HISTORY = 200;
  CS_SGCTRADER_HUB_NOTICES = 1000;
  // fallback period of the pump thread: the brokers wake it with
  // OnEventsReady, the period only covers the events a broker queues
  // without a signal (messages of its REST threads) and the time based
  // work of Pump; WaitFor rounds it up to the 15.6 ms system tick
  CS_SGCTRADER_HUB_PUMP_MS = 50;
  CS_SGCTRADER_HUB_SET_BROKERS = 'brokers';
  CS_SGCTRADER_HUB_SET_RISK = 'risk.';
  CS_SGCTRADER_HUB_SET_PAPER = 'paper.source';
  CS_SGCTRADER_HUB_BINANCE = 'binance';
  CS_SGCTRADER_HUB_BINANCE_SPOT = 'binance_spot';
  CS_SGCTRADER_HUB_BINANCE_USDM = 'binance_usdm';
  CS_SGCTRADER_HUB_OKX = 'okx';
  CS_SGCTRADER_HUB_BYBIT = 'bybit';
  CS_SGCTRADER_HUB_COINBASE = 'coinbase';
  CS_SGCTRADER_HUB_KUCOIN = 'kucoin';
  CS_SGCTRADER_HUB_KRAKEN = 'kraken';
  CS_SGCTRADER_HUB_GATE = 'gate';
  CS_SGCTRADER_HUB_KRAKEN_FUTURES = 'kraken_futures';
  CS_SGCTRADER_HUB_DERIBIT = 'deribit';
  CS_SGCTRADER_HUB_BITGET = 'bitget';
  CS_SGCTRADER_HUB_PAPER = 'paper';

type
  { panels with the same link colour follow one symbol; tlcNone follows none }
  TsgcTraderLinkColor = (tlcNone, tlcRed, tlcGreen, tlcBlue, tlcYellow);

  TsgcTraderHubLink = record
    BrokerKey: string;
    Symbol: string;
    { moves on every change of the group, 0 until the first one }
    Version: Int64;
  end;

  TsgcTraderHubStatus = record
    State: TsgcTraderSessionState;
    TradingAllowed: Boolean;
    TradingLocked: Boolean;
    MarketDataLive: Boolean;
    LatencyMs: Double;
    BlockReason: string;
  end;

  { best first, at most CS_SGCTRADER_HUB_BOOK_DEPTH levels per side, in ticks
    and lots of the instrument (TryGetInstrument) }
  TsgcTraderHubBook = record
    { receive stamp (sgcTraderMonoMs) of the newest inbound message behind
      this snapshot, 0 when none (REST load, resubscribe refresh). Receive
      to painted latency: sgcTraderMonoMs - RecvStampMs when painted. Taken
      before the data is read, so a message applied meanwhile is in this
      snapshot but stamps the next one: the latency is never under reported.
      The same for the other snapshots below. }
    RecvStampMs: Int64;
    Symbol: string;
    Valid: Boolean;
    BookVersion: Int64;
    Bids: TsgcTraderBookLevels;
    Asks: TsgcTraderBookLevels;
    HasSpread: Boolean;
    SpreadTicks: Int64;
  end;

  { newest first, at most CS_SGCTRADER_HUB_TRADES }
  TsgcTraderHubTrades = record
    // see TsgcTraderHubBook.RecvStampMs
    RecvStampMs: Int64;
    Symbol: string;
    Trades: TArray<TsgcTraderTrade>;
  end;

  TsgcTraderHubTicker = record
    // see TsgcTraderHubBook.RecvStampMs
    RecvStampMs: Int64;
    Ticker: TsgcTraderTicker;
    HasFunding: Boolean;
    Funding: TsgcTraderFunding;
  end;

  { the bars themselves are read from CandleSeries (thread safe). HistoryVersion
    moves when bars were added or merged (count, oldest or newest open time
    changed): reload the history. Otherwise only the live last bar changed:
    Last is the bar for UpdateLastOHLC. }
  TsgcTraderHubCandles = record
    // see TsgcTraderHubBook.RecvStampMs
    RecvStampMs: Int64;
    Symbol: string;
    Interval: TsgcTraderInterval;
    SeriesVersion: Int64;
    HistoryVersion: Int64;
    Count: Integer;
    OldestOpenTime: Int64;
    NewestOpenTime: Int64;
    HasLast: Boolean;
    Last: TsgcTraderCandle;
  end;

  { Fills, History: as the order manager returns them (RecentFills, History);
    Funding: of the symbols with a position, where the venue has it }
  TsgcTraderHubAccount = record
    OrdersVersion: Int64;
    OpenOrders: TArray<TsgcTraderOrder>;
    History: TArray<TsgcTraderOrder>;
    Fills: TArray<TsgcTraderFill>;
    Balances: TArray<TsgcTraderBalance>;
    Positions: TArray<TsgcTraderPosition>;
    Funding: TArray<TsgcTraderFunding>;
  end;

  TsgcTraderHubNoticeKind = (hnkFill, hnkReject, hnkDisconnect, hnkMarginCall,
    hnkConfirm, hnkError, hnkInfo);

  { Order: hnkReject and hnkConfirm (the order to confirm with PlaceOrder and
    aConfirmed True); Fill: hnkFill }
  TsgcTraderHubNotice = record
    Kind: TsgcTraderHubNoticeKind;
    BrokerKey: string;
    Symbol: string;
    Title: string;
    Text: string;
    Order: TsgcTraderOrder;
    Fill: TsgcTraderFill;
    Time: Int64;
  end;

  TsgcTraderHubRefusal = (hrNone, hrUnknownBroker, hrNotLive, hrLocked,
    hrUnknownSymbol, hrUnknownOrder, hrNoPosition, hrNoCapability, hrInvalid,
    hrRisk, hrConfirm);

  TsgcTraderHubResult = record
    Refusal: TsgcTraderHubRefusal;
    Reason: string;
    ClientOrderId: string;
    function Accepted: Boolean;
  end;

  TsgcTraderHub = class
  private type
    TEntry = class
    public
      Key: string;
      Broker: TsgcTraderBroker;
      Owned: Boolean;
      PreRisk: TsgcTraderRiskGuard;
      Status: TsgcTraderSlot<TsgcTraderHubStatus>;
      Account: TsgcTraderSlot<TsgcTraderHubAccount>;
      // pump only
      Events: TArray<TsgcTraderBrokerEvent>;
      AccountDirty: Boolean;
      HasStatus: Boolean;
      LastStatus: TsgcTraderHubStatus;
      HasAccount: Boolean;
      LastAccount: string;
      LastState: TsgcTraderSessionState;
      // the last status written to the log, with the paper market data source
      LogValid: Boolean;
      LogStatus: TsgcTraderHubStatus;
      LogSourceState: TsgcTraderSessionState;
      LogSourceLive: Boolean;
      LogSourceBlock: string;
      // reduce only cleanup: the symbols with a non zero position at the last
      // look, and whether that look was Live
      FlatLive: Boolean;
      Held: TDictionary<string, Boolean>;
      HeldNext: TDictionary<string, Boolean>;
      constructor Create(const aKey: string; aBroker: TsgcTraderBroker;
        aOwned: Boolean; const aClock: TsgcTraderTimeSource);
      destructor Destroy; override;
    end;

    TStore = class
    public
      Entry: TEntry;
      Symbol: string;
      Stream: TsgcTraderStream;
      Interval: TsgcTraderInterval;
      // hub lock
      RefCount: Integer;
      Refresh: Boolean;
      // pump only
      Dirty: Boolean;
      HasValue: Boolean;
      LastVersion: Int64;
      LastValid: Boolean;
      LastCount: Integer;
      LastOldest: Int64;
      LastNewest: Int64;
      HistoryVersion: Int64;
      LastTradeId: string;
      LastTicker: TsgcTraderHubTicker;
      Book: TsgcTraderSlot<TsgcTraderHubBook>;
      Trades: TsgcTraderSlot<TsgcTraderHubTrades>;
      Ticker: TsgcTraderSlot<TsgcTraderHubTicker>;
      Candles: TsgcTraderSlot<TsgcTraderHubCandles>;
      constructor Create(aEntry: TEntry; const aSymbol: string;
        aStream: TsgcTraderStream; aInterval: TsgcTraderInterval);
      destructor Destroy; override;
    end;

    TPumpThread = class(TThread)
    private
      FOwner: TsgcTraderHub;
    protected
      procedure Execute; override;
    public
      constructor Create(aOwner: TsgcTraderHub);
    end;
  private
    FTimeSource: TsgcTraderTimeSource;
    FUsePump: Boolean;
    FLock: TCriticalSection;
    FEntries: TObjectList<TEntry>;
    // disk cache of the candle series (LoadFromSettings), set on every
    // broker by Start
    FCandleCache: TsgcTraderCandleCache;
    FStoreList: TObjectList<TStore>;
    FStores: TDictionary<string, TStore>;
    FHandles: TDictionary<Integer, TStore>;
    FNextHandle: Integer;
    FStarted: Boolean;
    FStopped: Boolean;
    FRefreshPending: Boolean;
    FDirty: TList<TStore>;
    FNotices: TsgcTraderQueue<TsgcTraderHubNotice>;
    FLinks: array [TsgcTraderLinkColor] of TsgcTraderHubLink;
    FActiveBroker: string;
    FActiveBrokerVersion: Int64;
    FPump: TPumpThread;
    FWake: TEvent;
    FPublishSignal: TEvent;
    FPumpRounds: Integer;
    function DoNow: Int64;
    procedure DoWakePump;
    function DoFindEntry(const aKey: string): TEntry;
    function DoStoreKey(aEntry: TEntry; const aSymbol: string;
      aStream: TsgcTraderStream; aInterval: TsgcTraderInterval): string;
    function DoGetStore(aHandle: Integer; aStream: TsgcTraderStream): TStore;
    procedure DoMarkStore(aEntry: TEntry; const aSymbol: string;
      aStream: TsgcTraderStream; aInterval: TsgcTraderInterval);
    procedure DoPush(aNotice: TsgcTraderHubNotice);
    function DoPumpEntry(aEntry: TEntry): Boolean;
    procedure DoEventNotice(aEntry: TEntry;
      const aEvent: TsgcTraderBrokerEvent);
    procedure DoPublishStore(aStore: TStore);
    procedure DoPublishBook(aStore: TStore);
    procedure DoPublishTrades(aStore: TStore);
    procedure DoPublishTicker(aStore: TStore);
    procedure DoPublishCandles(aStore: TStore);
    procedure DoPublishStatus(aEntry: TEntry);
    procedure DoPublishAccount(aEntry: TEntry);
    procedure DoCheckFlat(aEntry: TEntry; aLive: Boolean);
    procedure DoCancelReduceOnly(aEntry: TEntry; const aSymbol: string);
    function DoCheckTrading(aEntry: TEntry; const aKey: string;
      out aResult: TsgcTraderHubResult): Boolean;
    function DoRiskCheck(aEntry: TEntry; const aOrder: TsgcTraderOrder;
      aConfirmed: Boolean; out aResult: TsgcTraderHubResult): Boolean;
    function DoReferencePrice(aEntry: TEntry; const aSymbol: string;
      const aInstrument: TsgcTraderInstrument): TsgcTraderDecimal;
    function DoPositionQty(aEntry: TEntry; const aSymbol: string)
      : TsgcTraderDecimal;
  protected
    { the adapter of an id of sgcTraderHubBrokerIds, nil for another id and
      for the testnet of a venue that has none; protected for the QA tests }
    function DoNewAdapter(const aId, aProfile: string; aTestnet: Boolean)
      : TsgcTraderBroker;
  public
    { aTimeSource nil uses sgcTraderUtcNowMs (notice times, adapters created
      by LoadFromSettings, the pre trade risk guards) }
    constructor Create(const aTimeSource: TsgcTraderTimeSource = nil;
      aPumpThread: Boolean = True);
    destructor Destroy; override;
    { --- owner thread, before Start --- }
    { False (the broker is not taken) when aKey is empty or known or the hub
      was started }
    function AddBroker(const aKey: string; aBroker: TsgcTraderBroker;
      aOwned: Boolean = True): Boolean;
    { the paper broker and the brokers of the settings (see the unit header);
      aCredentials nil: no API keys }
    procedure LoadFromSettings(aSettings: TsgcTraderSettings;
      aCredentials: TsgcTraderCredentials);
    { --- owner thread --- }
    { starts every broker and the pump thread; once }
    procedure Start;
    { stops the pump thread, then every broker (each one disconnects and
      ends its threads); final }
    procedure Stop;
    { --- pump (one thread at a time) --- }
    { True when broker events were drained }
    function Pump: Boolean;
    { --- any thread --- }
    { rounds of the pump thread since Start (diagnostics and tests) }
    function PumpRounds: Integer;
    function BrokerCount: Integer;
    function BrokerKeys: TArray<string>;
    function Capabilities(const aBrokerKey: string)
      : TsgcTraderBrokerCapabilities;
    function TryGetInstrument(const aBrokerKey, aSymbol: string;
      out aInstrument: TsgcTraderInstrument): Boolean;
    { the unified symbols of the instrument registry of a broker, sorted,
      copied under the registry lock; False when the registry did not change
      since aVersion (aSymbols is then empty) and for an unknown broker }
    function TryReadInstrumentSymbols(const aBrokerKey: string;
      var aVersion: Int64; out aSymbols: TArray<string>): Boolean;
    function TryReadStatus(const aBrokerKey: string; var aVersion: Int64;
      out aStatus: TsgcTraderHubStatus): Boolean;
    function TryReadAccount(const aBrokerKey: string; var aVersion: Int64;
      out aAccount: TsgcTraderHubAccount): Boolean;
    { a handle > 0, 0 for an unknown broker or an empty symbol; aInterval
      only applies to stCandles }
    function Subscribe(const aBrokerKey, aSymbol: string;
      aStream: TsgcTraderStream; aInterval: TsgcTraderInterval = ti1m): Integer;
    function Unsubscribe(aHandle: Integer): Boolean;
    { diagnostic, read only: the handles that Subscribe returned and
      Unsubscribe has not released yet, of every broker when aBrokerKey is
      empty, else of that broker (0 for an unknown key); any thread, no
      allocation }
    function SubscriptionCount(const aBrokerKey: string = ''): Integer;
    { False (aValue empty) for an unknown handle or one of another stream }
    function TryReadBook(aHandle: Integer; var aVersion: Int64;
      out aBook: TsgcTraderHubBook): Boolean;
    function TryReadTrades(aHandle: Integer; var aVersion: Int64;
      out aTrades: TsgcTraderHubTrades): Boolean;
    function TryReadTicker(aHandle: Integer; var aVersion: Int64;
      out aTicker: TsgcTraderHubTicker): Boolean;
    function TryReadCandles(aHandle: Integer; var aVersion: Int64;
      out aCandles: TsgcTraderHubCandles): Boolean;
    { the thread safe series of a candles handle (nil until the broker has
      it); CopyRange / CopyLast for the history }
    function CandleSeries(aHandle: Integer): TsgcTraderCandleSeries;
    { older bars of a candles handle (backfill), merged into CandleSeries }
    function RequestCandles(aHandle: Integer; aEndTime: Int64;
      aCount: Integer): Boolean;
    { --- commands, any thread (see the unit header) --- }
    function PlaceOrder(const aBrokerKey: string; const aOrder: TsgcTraderOrder;
      aConfirmed: Boolean = False): TsgcTraderHubResult;
    function AmendOrder(const aBrokerKey, aClientOrderId: string;
      const aNewPrice, aNewQty: TsgcTraderDecimal; aConfirmed: Boolean = False)
      : TsgcTraderHubResult;
    function CancelOrder(const aBrokerKey, aClientOrderId: string)
      : TsgcTraderHubResult;
    { aSymbol empty: every symbol }
    function CancelAll(const aBrokerKey: string; const aSymbol: string = '')
      : TsgcTraderHubResult;
    { reduce only market order for the whole position of aSymbol }
    function ClosePosition(const aBrokerKey, aSymbol: string;
      aConfirmed: Boolean = False): TsgcTraderHubResult;
    function SetLeverage(const aBrokerKey, aSymbol: string; aLeverage: Integer)
      : TsgcTraderHubResult;
    function SetMarginMode(const aBrokerKey, aSymbol: string;
      aMode: TsgcTraderMarginMode): TsgcTraderHubResult;
    { aBrokerKey empty: every broker }
    function KillSwitch(const aBrokerKey: string = ''): TsgcTraderHubResult;
    { undoes KillSwitch (or risk.tradingLocked) for one broker: hrNotLive
      unless the session is Live and allows trading, hrInvalid when trading
      is not locked, hrConfirm while aConfirmed is False. Logged; the status
      (TradingLocked) moves on the next pump, which is woken at once }
    function UnlockTrading(const aBrokerKey: string;
      aConfirmed: Boolean = False): TsgcTraderHubResult;
    { --- UI thread --- }
    { notifies the panels of aColor (they poll GetLink); ignored for tlcNone
      and when nothing changed }
    procedure SetLinkSymbol(aColor: TsgcTraderLinkColor;
      const aBrokerKey, aSymbol: string);
    function GetLink(aColor: TsgcTraderLinkColor): TsgcTraderHubLink;
    { the broker of the panels with tlcNone (the toolbar selector); unknown
      keys are ignored; ActiveBrokerVersion moves on every change }
    procedure SetActiveBroker(const aBrokerKey: string);
    { the key set by SetActiveBroker, else the first paper broker, else the
      first broker, else empty }
    function ActiveBroker: string;
    property ActiveBrokerVersion: Int64 read FActiveBrokerVersion;
    { up to aMax notifications in the order they happened }
    function DrainNotices(var aItems: TArray<TsgcTraderHubNotice>;
      aMax: Integer = 100): Integer;
    property Started: Boolean read FStarted;
    { auto reset event, set after every publish of a book, trades or candles
      snapshot (on the pump thread or the Pump caller), so the UI frame clock
      can wake at once instead of at its next frame; ticker, status and
      account publishes do not set it. Owned by the hub: a waiter that may
      outlive the hub waits on a duplicate of the handle }
    property PublishSignal: TEvent read FPublishSignal;
  end;

  { the broker ids TsgcTraderHub.DoNewAdapter creates, in the order of its
    branches (binance is the short id of binance_spot); the broker list of the
    Settings dialog }
function sgcTraderHubBrokerIds: TArray<string>;

implementation

uses
  System.StrUtils, System.Math, System.TypInfo,
  // sgc
  sgcTrader_Log;

const
  CS_SESSION_NAMES: array [TsgcTraderSessionState] of string = ('stopped',
    'connecting', 'authenticating', 'syncing', 'live', 'degraded');
  CS_MAX_PROFILES = 32;

function DoRefuse(aRefusal: TsgcTraderHubRefusal; const aReason: string)
  : TsgcTraderHubResult;
begin
  Result := Default (TsgcTraderHubResult);
  Result.Refusal := aRefusal;
  Result.Reason := aReason;
end;

function DoNewNotice(aKind: TsgcTraderHubNoticeKind;
  const aKey, aSymbol, aTitle, aText: string): TsgcTraderHubNotice;
begin
  Result := Default (TsgcTraderHubNotice);
  Result.Kind := aKind;
  Result.BrokerKey := aKey;
  Result.Symbol := aSymbol;
  Result.Title := aTitle;
  Result.Text := aText;
end;

function DoSameTicker(const A, B: TsgcTraderHubTicker): Boolean;
begin
  Result := (A.Ticker.Symbol = B.Ticker.Symbol) and
    (A.Ticker.Last = B.Ticker.Last) and (A.Ticker.Bid = B.Ticker.Bid) and
    (A.Ticker.Ask = B.Ticker.Ask) and (A.Ticker.BidQty = B.Ticker.BidQty) and
    (A.Ticker.AskQty = B.Ticker.AskQty) and
    (A.Ticker.High24h = B.Ticker.High24h) and
    (A.Ticker.Low24h = B.Ticker.Low24h) and
    (A.Ticker.Volume24h = B.Ticker.Volume24h) and
    (A.Ticker.QuoteVolume24h = B.Ticker.QuoteVolume24h) and
    (A.Ticker.Change24hPct = B.Ticker.Change24hPct) and
    (A.Ticker.Time = B.Ticker.Time) and (A.HasFunding = B.HasFunding) and
    (A.Funding.Symbol = B.Funding.Symbol) and (A.Funding.Rate = B.Funding.Rate)
    and (A.Funding.NextTime = B.Funding.NextTime) and
    (A.Funding.MarkPrice = B.Funding.MarkPrice) and
    (A.Funding.IndexPrice = B.Funding.IndexPrice);
end;

procedure DoSetCredentials(aBroker: TsgcTraderBroker;
  const aSecret: TsgcTraderApiSecret);
begin
  if aBroker is TsgcTraderBroker_BinanceSpot then
    TsgcTraderBroker_BinanceSpot(aBroker).SetCredentials(aSecret.ApiKey,
      aSecret.ApiSecret)
  else if aBroker is TsgcTraderBroker_BinanceUSDM then
    TsgcTraderBroker_BinanceUSDM(aBroker).SetCredentials(aSecret.ApiKey,
      aSecret.ApiSecret)
  else if aBroker is TsgcTraderBroker_Bybit then
    TsgcTraderBroker_Bybit(aBroker).SetCredentials(aSecret.ApiKey,
      aSecret.ApiSecret)
  else if aBroker is TsgcTraderBroker_OKX then
    TsgcTraderBroker_OKX(aBroker).SetCredentials(aSecret.ApiKey,
      aSecret.ApiSecret, aSecret.Passphrase)
  else if aBroker is TsgcTraderBroker_Coinbase then
    TsgcTraderBroker_Coinbase(aBroker).SetCredentials(aSecret.ApiKey,
      aSecret.ApiSecret)
  else if aBroker is TsgcTraderBroker_Kucoin then
    TsgcTraderBroker_Kucoin(aBroker).SetCredentials(aSecret.ApiKey,
      aSecret.ApiSecret, aSecret.Passphrase)
  else if aBroker is TsgcTraderBroker_Kraken then
    TsgcTraderBroker_Kraken(aBroker).SetCredentials(aSecret.ApiKey,
      aSecret.ApiSecret)
  else if aBroker is TsgcTraderBroker_Gate then
    TsgcTraderBroker_Gate(aBroker).SetCredentials(aSecret.ApiKey,
      aSecret.ApiSecret)
  else if aBroker is TsgcTraderBroker_Deribit then
    TsgcTraderBroker_Deribit(aBroker).SetCredentials(aSecret.ApiKey,
      aSecret.ApiSecret)
  else if aBroker is TsgcTraderBroker_KrakenFutures then
    TsgcTraderBroker_KrakenFutures(aBroker).SetCredentials(aSecret.ApiKey,
      aSecret.ApiSecret)
  else if aBroker is TsgcTraderBroker_Bitget then
    TsgcTraderBroker_Bitget(aBroker).SetCredentials(aSecret.ApiKey,
      aSecret.ApiSecret, aSecret.Passphrase);
end;

{ TsgcTraderHubResult }

function TsgcTraderHubResult.Accepted: Boolean;
begin
  Result := Refusal = hrNone;
end;

{ TsgcTraderHub.TEntry }

constructor TsgcTraderHub.TEntry.Create(const aKey: string;
  aBroker: TsgcTraderBroker; aOwned: Boolean;
  const aClock: TsgcTraderTimeSource);
begin
  inherited Create;
  Key := aKey;
  Broker := aBroker;
  Owned := aOwned;
  PreRisk := TsgcTraderRiskGuard.Create(aClock);
  Status := TsgcTraderSlot<TsgcTraderHubStatus>.Create;
  Account := TsgcTraderSlot<TsgcTraderHubAccount>.Create;
  LastState := tssStopped;
  Held := TDictionary<string, Boolean>.Create;
  HeldNext := TDictionary<string, Boolean>.Create;
end;

destructor TsgcTraderHub.TEntry.Destroy;
begin
  if Owned then
    FreeAndNil(Broker);
  PreRisk.Free;
  Status.Free;
  Account.Free;
  Held.Free;
  HeldNext.Free;
  inherited;
end;

{ TsgcTraderHub.TStore }

constructor TsgcTraderHub.TStore.Create(aEntry: TEntry; const aSymbol: string;
  aStream: TsgcTraderStream; aInterval: TsgcTraderInterval);
begin
  inherited Create;
  Entry := aEntry;
  Symbol := aSymbol;
  Stream := aStream;
  Interval := aInterval;
  case aStream of
    stBook:
      Book := TsgcTraderSlot<TsgcTraderHubBook>.Create;
    stTrades:
      Trades := TsgcTraderSlot<TsgcTraderHubTrades>.Create;
    stTicker:
      Ticker := TsgcTraderSlot<TsgcTraderHubTicker>.Create;
    stCandles:
      Candles := TsgcTraderSlot<TsgcTraderHubCandles>.Create;
  end;
end;

destructor TsgcTraderHub.TStore.Destroy;
begin
  Book.Free;
  Trades.Free;
  Ticker.Free;
  Candles.Free;
  inherited;
end;

{ TsgcTraderHub.TPumpThread }

constructor TsgcTraderHub.TPumpThread.Create(aOwner: TsgcTraderHub);
begin
  FOwner := aOwner;
  inherited Create(False);
end;

procedure TsgcTraderHub.TPumpThread.Execute;
begin
  while not Terminated do
  begin
    try
      FOwner.Pump;
    except
      on E: Exception do
        FOwner.DoPush(DoNewNotice(hnkError, '', '', 'Hub', E.Message));
    end;
    TInterlocked.Increment(FOwner.FPumpRounds);
    // auto reset event: the signals of a burst collapse into one round
    FOwner.FWake.WaitFor(CS_SGCTRADER_HUB_PUMP_MS);
  end;
end;

{ TsgcTraderHub }

constructor TsgcTraderHub.Create(const aTimeSource: TsgcTraderTimeSource;
  aPumpThread: Boolean);
begin
  inherited Create;
  FTimeSource := aTimeSource;
  if not Assigned(FTimeSource) then
    FTimeSource := function: Int64 begin Result := sgcTraderUtcNowMs;
end;
FUsePump := aPumpThread;
FLock := TCriticalSection.Create;
FEntries := TObjectList<TEntry>.Create(True);
FStoreList := TObjectList<TStore>.Create(True);
FStores := TDictionary<string, TStore>.Create;
FHandles := TDictionary<Integer, TStore>.Create;
FDirty := TList<TStore>.Create;
FNotices := TsgcTraderQueue<TsgcTraderHubNotice>.Create
  (CS_SGCTRADER_HUB_NOTICES);
FWake := TEvent.Create(nil, False, False, '');
FPublishSignal := TEvent.Create(nil, False, False, '');
end;

destructor TsgcTraderHub.Destroy;
begin
  Stop;
  FreeAndNil(FHandles);
  FreeAndNil(FStores);
  FreeAndNil(FStoreList);
  FreeAndNil(FDirty);
  // frees the owned brokers (stopped by Stop)
  FreeAndNil(FEntries);
  // after the brokers: waits for the writes they queued at Stop
  FreeAndNil(FCandleCache);
  FreeAndNil(FNotices);
  FreeAndNil(FWake);
  FreeAndNil(FPublishSignal);
  FreeAndNil(FLock);
  inherited;
end;

function TsgcTraderHub.DoNow: Int64;
begin
  Result := FTimeSource();
end;

function TsgcTraderHub.DoFindEntry(const aKey: string): TEntry;
var
  i: Integer;
begin
  for i := 0 to FEntries.Count - 1 do
    if SameText(FEntries[i].Key, aKey) then
      Exit(FEntries[i]);
  Result := nil;
end;

function TsgcTraderHub.DoStoreKey(aEntry: TEntry; const aSymbol: string;
  aStream: TsgcTraderStream; aInterval: TsgcTraderInterval): string;
begin
  if aStream <> stCandles then
    aInterval := ti1m;
  Result := aEntry.Key + '|' + aSymbol + '|' + IntToStr(Ord(aStream)) + '|' +
    IntToStr(Ord(aInterval));
end;

function TsgcTraderHub.DoGetStore(aHandle: Integer;
  aStream: TsgcTraderStream): TStore;
begin
  FLock.Enter;
  try
    if not FHandles.TryGetValue(aHandle, Result) or (Result.Stream <> aStream)
    then
      Result := nil;
  finally
    FLock.Leave;
  end;
end;

procedure TsgcTraderHub.DoMarkStore(aEntry: TEntry; const aSymbol: string;
  aStream: TsgcTraderStream; aInterval: TsgcTraderInterval);
var
  oStore: TStore;
begin
  if FStores.TryGetValue(DoStoreKey(aEntry, aSymbol, aStream, aInterval),
    oStore) and (oStore.RefCount > 0) and not oStore.Dirty then
  begin
    oStore.Dirty := True;
    FDirty.Add(oStore);
  end;
end;

procedure TsgcTraderHub.DoPush(aNotice: TsgcTraderHubNotice);
var
  vLevel: TsgcTraderLogLevel;
begin
  if aNotice.Time = 0 then
    aNotice.Time := DoNow;
  // every notification also goes to the log
  case aNotice.Kind of
    hnkError:
      vLevel := tllError;
    hnkReject, hnkDisconnect, hnkMarginCall:
      vLevel := tllWarn;
  else
    vLevel := tllInfo;
  end;
  if sgcTraderLog.IsEnabled(vLevel) then
    sgcTraderLog.Log(vLevel, 'Notice', sgcTraderRedact(Format('%s %s %s: %s',
      [aNotice.BrokerKey, aNotice.Symbol, aNotice.Title, aNotice.Text])));
  FNotices.Push(aNotice, not(aNotice.Kind in [hnkError, hnkInfo]));
end;

function TsgcTraderHub.AddBroker(const aKey: string; aBroker: TsgcTraderBroker;
  aOwned: Boolean): Boolean;
begin
  Result := (aKey <> '') and (aBroker <> nil) and not FStarted and
    not FStopped and (DoFindEntry(aKey) = nil);
  if Result then
    FEntries.Add(TEntry.Create(LowerCase(aKey), aBroker, aOwned, FTimeSource));
end;

function sgcTraderHubBrokerIds: TArray<string>;
begin
  // the order of the branches of TsgcTraderHub.DoNewAdapter
  Result := [CS_SGCTRADER_HUB_BINANCE, CS_SGCTRADER_HUB_BINANCE_SPOT,
    CS_SGCTRADER_HUB_BINANCE_USDM, CS_SGCTRADER_HUB_OKX,
    CS_SGCTRADER_HUB_COINBASE, CS_SGCTRADER_HUB_BYBIT, CS_SGCTRADER_HUB_KUCOIN,
    CS_SGCTRADER_HUB_KRAKEN, CS_SGCTRADER_HUB_GATE,
    CS_SGCTRADER_HUB_KRAKEN_FUTURES, CS_SGCTRADER_HUB_DERIBIT,
    CS_SGCTRADER_HUB_BITGET];
end;

function TsgcTraderHub.DoNewAdapter(const aId, aProfile: string;
  aTestnet: Boolean): TsgcTraderBroker;
var
  oSpot: TsgcTraderBroker_BinanceSpot;
  oUSDM: TsgcTraderBroker_BinanceUSDM;
  oOKX: TsgcTraderBroker_OKX;
  oBybit: TsgcTraderBroker_Bybit;
  oKucoin: TsgcTraderBroker_Kucoin;
  oDeribit: TsgcTraderBroker_Deribit;
begin
  Result := nil;
  // only the ids of sgcTraderHubBrokerIds: a branch whose id is not in that
  // list creates nothing, so the list of the Settings dialog cannot miss one
  if IndexText(aId, sgcTraderHubBrokerIds) < 0 then
    Exit;
  if SameText(aId, CS_SGCTRADER_HUB_BINANCE) or
    SameText(aId, CS_SGCTRADER_HUB_BINANCE_SPOT) then
  begin
    oSpot := TsgcTraderBroker_BinanceSpot.Create(CS_SGCTRADER_HUB_BINANCE_SPOT,
      aProfile, FTimeSource);
    oSpot.TestNet := aTestnet;
    Result := oSpot;
  end
  else if SameText(aId, CS_SGCTRADER_HUB_BINANCE_USDM) then
  begin
    oUSDM := TsgcTraderBroker_BinanceUSDM.Create(CS_SGCTRADER_HUB_BINANCE_USDM,
      aProfile, FTimeSource);
    oUSDM.TestNet := aTestnet;
    Result := oUSDM;
  end
  else if SameText(aId, CS_SGCTRADER_HUB_OKX) then
  begin
    // ... SPOT and SWAP of the unified account; TestNet is OKX demo trading
    oOKX := TsgcTraderBroker_OKX.Create(CS_SGCTRADER_HUB_OKX, aProfile,
      FTimeSource);
    oOKX.TestNet := aTestnet;
    Result := oOKX;
  end
  else if SameText(aId, CS_SGCTRADER_HUB_COINBASE) and not aTestnet then
    // ... Advanced Trade spot only; Coinbase has no testnet, a testnet
    // ... profile gets no broker (never the live venue)
    Result := TsgcTraderBroker_Coinbase.Create(CS_SGCTRADER_HUB_COINBASE,
      aProfile, FTimeSource)
  else if SameText(aId, CS_SGCTRADER_HUB_BYBIT) then
  begin
    // ... spot and linear of the unified trading account
    oBybit := TsgcTraderBroker_Bybit.Create(CS_SGCTRADER_HUB_BYBIT, aProfile,
      FTimeSource);
    oBybit.TestNet := aTestnet;
    Result := oBybit;
  end
  else if SameText(aId, CS_SGCTRADER_HUB_KUCOIN) and not aTestnet then
  begin
    // ... spot and USDT perpetuals of a Classic account; KuCoin has no
    // ... testnet or demo
    oKucoin := TsgcTraderBroker_Kucoin.Create(CS_SGCTRADER_HUB_KUCOIN, aProfile,
      FTimeSource);
    Result := oKucoin;
  end
  else if SameText(aId, CS_SGCTRADER_HUB_KRAKEN) and not aTestnet then
    // ... Kraken Spot with trading; Kraken has no spot testnet
    Result := TsgcTraderBroker_Kraken.Create(CS_SGCTRADER_HUB_KRAKEN, aProfile,
      FTimeSource)
  else if SameText(aId, CS_SGCTRADER_HUB_GATE) then
    // ... Gate spot and USDT perpetuals with trading; the testnet is
    // ... a host of its own (api-testnet.gateapi.io, ws-testnet.gate.com)
    Result := TsgcTraderBroker_Gate.Create(CS_SGCTRADER_HUB_GATE, aProfile,
      FTimeSource, aTestnet)
  else if SameText(aId, CS_SGCTRADER_HUB_KRAKEN_FUTURES) and not aTestnet then
    // ... Kraken Futures PF_ linear perpetuals with trading, over the
    // ... unified WebSocket, which has no demo endpoint
    Result := TsgcTraderBroker_KrakenFutures.Create
      (CS_SGCTRADER_HUB_KRAKEN_FUTURES, aProfile, FTimeSource)
  else if SameText(aId, CS_SGCTRADER_HUB_DERIBIT) then
  begin
    // ... USDC linear perpetuals and spot with trading; TestNet is
    // ... test.deribit.com
    oDeribit := TsgcTraderBroker_Deribit.Create(CS_SGCTRADER_HUB_DERIBIT,
      aProfile, FTimeSource);
    oDeribit.TestNet := aTestnet;
    Result := oDeribit;
  end
  else if SameText(aId, CS_SGCTRADER_HUB_BITGET) then
    // ... Bitget UTA (V3) spot, USDT and USDC perpetuals with trading; the
    // ... testnet is the demo host wspap.bitget.com
    Result := TsgcTraderBroker_Bitget.Create(CS_SGCTRADER_HUB_BITGET, aProfile,
      FTimeSource, aTestnet);
end;

procedure TsgcTraderHub.LoadFromSettings(aSettings: TsgcTraderSettings;
  aCredentials: TsgcTraderCredentials);
var
  i, vCount: Integer;
  vPath, vBroker, vProfile, vSource: string;
  oAdapter: TsgcTraderBroker;
  oPaper: TsgcTraderBroker_Paper;
  vPaper: TsgcTraderPaperSettings;
  vSecret: TsgcTraderApiSecret;
  vLimits: TsgcTraderRiskLimits;
begin
  // candle history cache: <data folder>\candles, the newest bars per series
  if FCandleCache = nil then
    FCandleCache := TsgcTraderCandleCache.Create(TPath.Combine(aSettings.Folder,
      'candles'), CsgcTraderCandleCacheBars);
  // paper broker on the public market data of a real adapter
  vSource := LowerCase(Trim(aSettings.GetStr(CS_SGCTRADER_HUB_SET_PAPER,
    CS_SGCTRADER_HUB_BINANCE)));
  if vSource <> '' then
  begin
    oAdapter := DoNewAdapter(vSource, CS_SGCTRADER_HUB_PAPER, False);
    if oAdapter = nil then
      DoPush(DoNewNotice(hnkError, '', '', 'Paper broker',
        'unknown market data broker ' + vSource))
    else
    begin
      oPaper := TsgcTraderBroker_Paper.Create(oAdapter, FTimeSource);
      vPaper := TsgcTraderPaperSettings.CreateDefault;
      vPaper.StateFile := TPath.Combine(aSettings.Folder,
        'paper_' + vSource + '.json');
      oPaper.Settings := vPaper;
      if not AddBroker(CS_SGCTRADER_HUB_PAPER + ':' + vSource, oPaper) then
        oPaper.Free;
    end;
  end;
  // broker profiles of the Settings dialog
  vCount := Integer(Min(aSettings.GetInt(CS_SGCTRADER_HUB_SET_BROKERS +
    '.count', 0), CS_MAX_PROFILES));
  for i := 0 to vCount - 1 do
  begin
    vPath := Format('%s.p%d.', [CS_SGCTRADER_HUB_SET_BROKERS, i]);
    vBroker := LowerCase(Trim(aSettings.GetStr(vPath + 'broker', '')));
    vProfile := Trim(aSettings.GetStr(vPath + 'profile', ''));
    if (vBroker = '') or (vProfile = '') then
      Continue;
    oAdapter := DoNewAdapter(vBroker, vProfile,
      aSettings.GetBool(vPath + 'testnet', True));
    if oAdapter = nil then
    begin
      DoPush(DoNewNotice(hnkError, '', '', 'Broker', 'unknown broker id ' +
        vBroker));
      Continue;
    end;
    if aCredentials <> nil then
      try
        if aCredentials.TryLoad(vBroker, vProfile, vSecret) then
          DoSetCredentials(oAdapter, vSecret);
      except
        on E: Exception do
          DoPush(DoNewNotice(hnkError, LowerCase(vBroker + ':' + vProfile), '',
            'Credentials', E.Message));
      end;
    vSecret := Default (TsgcTraderApiSecret);
    if not AddBroker(vBroker + ':' + vProfile, oAdapter) then
      oAdapter.Free;
  end;
  // risk limits of the Settings dialog
  vLimits := TsgcTraderRiskLimits.CreateDefault;
  vLimits.MaxOrderNotional := aSettings.GetFloat(CS_SGCTRADER_HUB_SET_RISK +
    'maxOrderNotional', 0);
  vLimits.MaxPositionNotional := aSettings.GetFloat(CS_SGCTRADER_HUB_SET_RISK +
    'maxPositionNotional', 0);
  vLimits.MaxPriceDeviationPct := aSettings.GetFloat(CS_SGCTRADER_HUB_SET_RISK +
    'maxPriceDeviationPct', 0);
  vLimits.ConfirmAboveNotional := aSettings.GetFloat(CS_SGCTRADER_HUB_SET_RISK +
    'confirmAboveNotional', 0);
  vLimits.DoubleSubmitWindowMs := aSettings.GetInt(CS_SGCTRADER_HUB_SET_RISK +
    'doubleSubmitWindowMs', CS_SGCTRADER_DOUBLE_SUBMIT_MS);
  vLimits.TradingLocked := aSettings.GetBool(CS_SGCTRADER_HUB_SET_RISK +
    'tradingLocked', False);
  for i := 0 to FEntries.Count - 1 do
    FEntries[i].Broker.Risk.Limits := vLimits;
end;

procedure TsgcTraderHub.Start;
var
  i, vCount: Integer;
  oStore: TStore;
begin
  if FStarted or FStopped then
    Exit;
  for i := 0 to FEntries.Count - 1 do
    sgcTraderLog.Info('Hub', 'start broker %s (%s)',
      [FEntries[i].Key, FEntries[i].Broker.BrokerId]);
  vCount := 0;
  for i := 0 to FEntries.Count - 1 do
    try
      if FCandleCache <> nil then
        FEntries[i].Broker.CandleCache := FCandleCache;
      // the engine of the broker wakes the pump when it has queued events
      // (the paper broker: its own events; its source is only its tap)
      if FUsePump then
        FEntries[i].Broker.OnEventsReady := DoWakePump;
      FEntries[i].Broker.Start;
    except
      on E: Exception do
        DoPush(DoNewNotice(hnkError, FEntries[i].Key, '', 'Broker', E.Message));
    end;
  FLock.Enter;
  try
    for oStore in FStoreList do
      if oStore.RefCount > 0 then
      begin
        oStore.Entry.Broker.Subscribe(oStore.Symbol, [oStore.Stream],
          oStore.Interval);
        Inc(vCount);
      end;
    FStarted := True;
  finally
    FLock.Leave;
  end;
  sgcTraderLog.Info('Hub', 'started, %d subscriptions made before Start ' +
    'forwarded', [vCount]);
  if FUsePump then
    FPump := TPumpThread.Create(Self);
end;

procedure TsgcTraderHub.Stop;
var
  i: Integer;
begin
  if not FStarted then
    Exit;
  FLock.Enter;
  try
    FStarted := False;
    FStopped := True;
  finally
    FLock.Leave;
  end;
  if FPump <> nil then
  begin
    FPump.Terminate;
    FWake.SetEvent;
    FPump.WaitFor;
    FreeAndNil(FPump);
  end;
  // the paper broker stops its market data source itself
  // OnEventsReady is cleared once the engine thread that calls it has
  // ended, so no broker calls into this hub after Stop
  for i := 0 to FEntries.Count - 1 do
    try
      FEntries[i].Broker.Stop;
    finally
      FEntries[i].Broker.OnEventsReady := nil;
    end;
end;

function TsgcTraderHub.Pump: Boolean;
var
  i: Integer;
begin
  Result := False;
  for i := 0 to FEntries.Count - 1 do
    if DoPumpEntry(FEntries[i]) then
      Result := True;
end;

function TsgcTraderHub.DoPumpEntry(aEntry: TEntry): Boolean;
var
  i, vCount: Integer;
  oStore: TStore;
  vLive, vBroken, vDirty: Boolean;
begin
  vCount := aEntry.Broker.DrainEvents(aEntry.Events, 1000);
  Result := vCount > 0;
  FDirty.Clear;
  FLock.Enter;
  try
    for i := 0 to vCount - 1 do
      case aEntry.Events[i].Kind of
        bekBookChanged:
          DoMarkStore(aEntry, aEntry.Events[i].Symbol, stBook, ti1m);
        bekTrades:
          DoMarkStore(aEntry, aEntry.Events[i].Symbol, stTrades, ti1m);
        bekTicker:
          DoMarkStore(aEntry, aEntry.Events[i].Symbol, stTicker, ti1m);
        bekCandles:
          DoMarkStore(aEntry, aEntry.Events[i].Symbol, stCandles,
            aEntry.Events[i].Interval);
        bekOrderChanged, bekFill, bekPosition, bekBalance:
          aEntry.AccountDirty := True;
        bekInstrumentsLoaded:
          sgcTraderLog.Info('Hub', '%s instruments loaded: %d',
            [aEntry.Key, aEntry.Events[i].Version]);
      end;
    // stores subscribed again (any broker): publish what the broker has
    if FRefreshPending then
    begin
      FRefreshPending := False;
      for oStore in FStoreList do
        if oStore.Refresh then
        begin
          oStore.Refresh := False;
          if (oStore.RefCount > 0) and not oStore.Dirty then
          begin
            oStore.Dirty := True;
            FDirty.Add(oStore);
          end;
        end;
    end;
  finally
    FLock.Leave;
  end;
  // stores never go away before the hub, so they are used outside the lock
  for oStore in FDirty do
  begin
    oStore.Dirty := False;
    DoPublishStore(oStore);
  end;
  FDirty.Clear;
  vBroken := False;
  for i := 0 to vCount - 1 do
  begin
    DoEventNotice(aEntry, aEntry.Events[i]);
    if (aEntry.Events[i].Kind = bekSessionState) and
      (aEntry.Events[i].SessionState <> tssLive) then
      vBroken := True;
  end;
  DoPublishStatus(aEntry);
  vDirty := aEntry.AccountDirty or not aEntry.HasAccount;
  if vDirty then
  begin
    aEntry.AccountDirty := False;
    DoPublishAccount(aEntry);
  end;
  // the session left Live in between (also a reconnect within this batch):
  // the next look is a baseline
  if vBroken then
    aEntry.FlatLive := False;
  vLive := aEntry.Broker.Session.State = tssLive;
  if vDirty or vBroken or (vLive <> aEntry.FlatLive) then
    DoCheckFlat(aEntry, vLive);
end;

procedure TsgcTraderHub.DoEventNotice(aEntry: TEntry;
  const aEvent: TsgcTraderBrokerEvent);
var
  vNotice: TsgcTraderHubNotice;
  vLost: Boolean;
begin
  vNotice := DoNewNotice(hnkInfo, aEntry.Key, aEvent.Symbol, '', aEvent.Text);
  case aEvent.Kind of
    bekFill:
      begin
        vNotice.Kind := hnkFill;
        vNotice.Title := 'Order filled';
        vNotice.Symbol := aEvent.Fill.Symbol;
        vNotice.Fill := aEvent.Fill;
        vNotice.Text := Format('%s %s %s at %s',
          [sgcTraderEnumToStr(aEvent.Fill.Side), aEvent.Fill.Qty.ToString,
          aEvent.Fill.Symbol, aEvent.Fill.Price.ToString]);
      end;
    bekOrderChanged:
      begin
        if aEvent.Order.Status <> tosRejected then
          Exit;
        vNotice.Kind := hnkReject;
        vNotice.Title := 'Order rejected';
        vNotice.Symbol := aEvent.Order.Symbol;
        vNotice.Order := aEvent.Order;
        if aEvent.Order.RejectReason <> '' then
          vNotice.Text := aEvent.Order.RejectReason;
      end;
    bekRiskBlocked:
      begin
        vNotice.Kind := hnkReject;
        vNotice.Title := 'Order blocked by risk';
        vNotice.Symbol := aEvent.Order.Symbol;
        vNotice.Order := aEvent.Order;
      end;
    bekRiskConfirm:
      begin
        vNotice.Kind := hnkConfirm;
        vNotice.Title := 'Confirm order';
        vNotice.Symbol := aEvent.Order.Symbol;
        vNotice.Order := aEvent.Order;
      end;
    bekSessionState:
      begin
        vLost := (aEntry.LastState = tssLive) and
          not(aEvent.SessionState in [tssLive, tssStopped]);
        aEntry.LastState := aEvent.SessionState;
        if not vLost then
          Exit;
        vNotice.Kind := hnkDisconnect;
        vNotice.Title := 'Disconnected';
        if vNotice.Text = '' then
          vNotice.Text := 'session ' + CS_SESSION_NAMES[aEvent.SessionState];
      end;
    bekError:
      begin
        vNotice.Kind := hnkError;
        vNotice.Title := 'Error';
      end;
    bekInfo:
      if ContainsText(aEvent.Text, 'margin call') or
        ContainsText(aEvent.Text, 'liquidat') then
      begin
        vNotice.Kind := hnkMarginCall;
        vNotice.Title := 'Margin call';
      end
      else
        vNotice.Title := 'Info';
  else
    Exit;
  end;
  DoPush(vNotice);
end;

procedure TsgcTraderHub.DoPublishStore(aStore: TStore);
begin
  case aStore.Stream of
    stBook:
      DoPublishBook(aStore);
    stTrades:
      DoPublishTrades(aStore);
    stTicker:
      DoPublishTicker(aStore);
    stCandles:
      DoPublishCandles(aStore);
  end;
end;

procedure TsgcTraderHub.DoPublishBook(aStore: TStore);
var
  oBook: TsgcTraderOrderBook;
  vSnap: TsgcTraderHubBook;
begin
  oBook := aStore.Entry.Broker.Book(aStore.Symbol);
  if oBook = nil then
    Exit;
  vSnap := Default (TsgcTraderHubBook);
  vSnap.RecvStampMs := aStore.Entry.Broker.TakeRecvStamp(bekBookChanged,
    aStore.Symbol, aStore.Interval);
  vSnap.Symbol := aStore.Symbol;
  oBook.GetTop(CS_SGCTRADER_HUB_BOOK_DEPTH, vSnap.Bids, vSnap.Asks,
    vSnap.BookVersion);
  vSnap.Valid := oBook.IsValid;
  if (Length(vSnap.Bids) > 0) and (Length(vSnap.Asks) > 0) then
  begin
    vSnap.HasSpread := True;
    vSnap.SpreadTicks := vSnap.Asks[0].PriceTicks - vSnap.Bids[0].PriceTicks;
  end;
  if aStore.HasValue and (aStore.LastVersion = vSnap.BookVersion) and
    (aStore.LastValid = vSnap.Valid) then
    Exit;
  aStore.HasValue := True;
  aStore.LastVersion := vSnap.BookVersion;
  aStore.LastValid := vSnap.Valid;
  aStore.Book.Publish(vSnap);
  FPublishSignal.SetEvent;
end;

procedure TsgcTraderHub.DoPublishTrades(aStore: TStore);
var
  vSnap: TsgcTraderHubTrades;
  vId: string;
begin
  vSnap.RecvStampMs := aStore.Entry.Broker.TakeRecvStamp(bekTrades,
    aStore.Symbol, aStore.Interval);
  vSnap.Symbol := aStore.Symbol;
  vSnap.Trades := aStore.Entry.Broker.RecentTrades(aStore.Symbol,
    CS_SGCTRADER_HUB_TRADES);
  if Length(vSnap.Trades) = 0 then
    vId := ''
  else
    vId := vSnap.Trades[0].TradeId + '@' + IntToStr(vSnap.Trades[0].Time);
  if aStore.HasValue and (aStore.LastCount = Length(vSnap.Trades)) and
    (aStore.LastTradeId = vId) then
    Exit;
  aStore.HasValue := True;
  aStore.LastCount := Length(vSnap.Trades);
  aStore.LastTradeId := vId;
  aStore.Trades.Publish(vSnap);
  FPublishSignal.SetEvent;
end;

procedure TsgcTraderHub.DoPublishTicker(aStore: TStore);
var
  vSnap: TsgcTraderHubTicker;
begin
  vSnap := Default (TsgcTraderHubTicker);
  vSnap.RecvStampMs := aStore.Entry.Broker.TakeRecvStamp(bekTicker,
    aStore.Symbol, aStore.Interval);
  if not aStore.Entry.Broker.TryGetTicker(aStore.Symbol, vSnap.Ticker) then
    Exit;
  vSnap.HasFunding := aStore.Entry.Broker.TryGetFunding(aStore.Symbol,
    vSnap.Funding);
  if not vSnap.HasFunding then
    vSnap.Funding := Default (TsgcTraderFunding);
  if aStore.HasValue and DoSameTicker(aStore.LastTicker, vSnap) then
    Exit;
  aStore.HasValue := True;
  aStore.LastTicker := vSnap;
  aStore.Ticker.Publish(vSnap);
end;

procedure TsgcTraderHub.DoPublishCandles(aStore: TStore);
var
  oSeries: TsgcTraderCandleSeries;
  vSnap: TsgcTraderHubCandles;
begin
  oSeries := aStore.Entry.Broker.Candles(aStore.Symbol, aStore.Interval);
  if oSeries = nil then
    Exit;
  vSnap := Default (TsgcTraderHubCandles);
  vSnap.Symbol := aStore.Symbol;
  vSnap.Interval := aStore.Interval;
  vSnap.RecvStampMs := aStore.Entry.Broker.TakeRecvStamp(bekCandles,
    aStore.Symbol, aStore.Interval);
  vSnap.SeriesVersion := oSeries.Version;
  if aStore.HasValue and (aStore.LastVersion = vSnap.SeriesVersion) then
    Exit;
  vSnap.Count := oSeries.Count;
  vSnap.OldestOpenTime := oSeries.OldestOpenTime;
  vSnap.NewestOpenTime := oSeries.NewestOpenTime;
  if not aStore.HasValue or (aStore.LastCount <> vSnap.Count) or
    (aStore.LastOldest <> vSnap.OldestOpenTime) or
    (aStore.LastNewest <> vSnap.NewestOpenTime) then
    Inc(aStore.HistoryVersion);
  vSnap.HistoryVersion := aStore.HistoryVersion;
  vSnap.HasLast := oSeries.LastCandle(vSnap.Last);
  aStore.HasValue := True;
  aStore.LastVersion := vSnap.SeriesVersion;
  aStore.LastCount := vSnap.Count;
  aStore.LastOldest := vSnap.OldestOpenTime;
  aStore.LastNewest := vSnap.NewestOpenTime;
  aStore.Candles.Publish(vSnap);
  FPublishSignal.SetEvent;
end;

procedure TsgcTraderHub.DoPublishStatus(aEntry: TEntry);
var
  oBroker, oSource, oLatency: TsgcTraderBroker;
  vSnap: TsgcTraderHubStatus;
  vSourceState: TsgcTraderSessionState;
  vSourceLive: Boolean;
  vSourceBlock, vLine: string;
begin
  oBroker := aEntry.Broker;
  vSnap.State := oBroker.Session.State;
  vSnap.TradingAllowed := oBroker.Session.TradingAllowed;
  vSnap.TradingLocked := oBroker.Risk.IsLocked;
  vSnap.MarketDataLive := oBroker.Session.MarketDataLive;
  vSnap.BlockReason := oBroker.Session.BlockReason;
  // session changes go to the log, with the market data source of a paper
  // broker; the latency alone is not a change
  oSource := nil;
  if oBroker is TsgcTraderBroker_Paper then
    oSource := TsgcTraderBroker_Paper(oBroker).Source;
  // the latency of the session that receives the exchange event times: the
  // market data source of a paper broker, else the broker itself; the clock
  // offset (server minus local) corrects the samples once the clock synced.
  // Whole milliseconds, so the status does not move on every message
  oLatency := oBroker;
  if oSource <> nil then
    oLatency := oSource;
  if oLatency.Clock.HasSync then
    oLatency.Session.ClockOffsetMs := oLatency.Clock.Offset;
  vSnap.LatencyMs := Round(oLatency.Session.LatencyMs);
  vSourceState := tssStopped;
  vSourceLive := False;
  vSourceBlock := '';
  if oSource <> nil then
  begin
    vSourceState := oSource.Session.State;
    vSourceLive := oSource.Session.MarketDataLive;
    vSourceBlock := oSource.Session.BlockReason;
  end;
  if not aEntry.LogValid or (aEntry.LogStatus.State <> vSnap.State) or
    (aEntry.LogStatus.TradingAllowed <> vSnap.TradingAllowed) or
    (aEntry.LogStatus.TradingLocked <> vSnap.TradingLocked) or
    (aEntry.LogStatus.MarketDataLive <> vSnap.MarketDataLive) or
    (aEntry.LogStatus.BlockReason <> vSnap.BlockReason) or
    (aEntry.LogSourceState <> vSourceState) or
    (aEntry.LogSourceLive <> vSourceLive) or
    (aEntry.LogSourceBlock <> vSourceBlock) then
  begin
    aEntry.LogValid := True;
    aEntry.LogStatus := vSnap;
    aEntry.LogSourceState := vSourceState;
    aEntry.LogSourceLive := vSourceLive;
    aEntry.LogSourceBlock := vSourceBlock;
    vLine := Format('%s state %s, trading %s, locked %s, market data %s, ' +
      'block "%s"', [aEntry.Key, CS_SESSION_NAMES[vSnap.State],
      BoolToStr(vSnap.TradingAllowed, True), BoolToStr(vSnap.TradingLocked,
      True), BoolToStr(vSnap.MarketDataLive, True), vSnap.BlockReason]);
    if oSource <> nil then
      vLine := vLine + Format('; source %s state %s, market data %s, ' +
        'block "%s"', [oSource.BrokerId, CS_SESSION_NAMES[vSourceState],
        BoolToStr(vSourceLive, True), vSourceBlock]);
    sgcTraderLog.Info('Session', vLine);
  end;
  if aEntry.HasStatus and (aEntry.LastStatus.State = vSnap.State) and
    (aEntry.LastStatus.TradingAllowed = vSnap.TradingAllowed) and
    (aEntry.LastStatus.TradingLocked = vSnap.TradingLocked) and
    (aEntry.LastStatus.MarketDataLive = vSnap.MarketDataLive) and
    (aEntry.LastStatus.LatencyMs = vSnap.LatencyMs) and
    (aEntry.LastStatus.BlockReason = vSnap.BlockReason) then
    Exit;
  aEntry.HasStatus := True;
  aEntry.LastStatus := vSnap;
  aEntry.Status.Publish(vSnap);
end;

procedure TsgcTraderHub.DoPublishAccount(aEntry: TEntry);
var
  oBroker: TsgcTraderBroker;
  vSnap: TsgcTraderHubAccount;
  vFunding: TsgcTraderFunding;
  oPrint: TStringBuilder;
  vText: string;
  i: Integer;
begin
  oBroker := aEntry.Broker;
  vSnap.OrdersVersion := oBroker.Orders.Version;
  vSnap.OpenOrders := oBroker.Orders.OpenOrders;
  vSnap.History := oBroker.Orders.History(CS_SGCTRADER_HUB_HISTORY);
  vSnap.Fills := oBroker.Orders.RecentFills(CS_SGCTRADER_HUB_FILLS);
  vSnap.Balances := oBroker.Balances;
  vSnap.Positions := oBroker.Positions;
  vSnap.Funding := nil;
  for i := 0 to High(vSnap.Positions) do
    if oBroker.TryGetFunding(vSnap.Positions[i].Symbol, vFunding) then
      vSnap.Funding := vSnap.Funding + [vFunding];
  // what the account shows; the snapshot moves only when it changed
  oPrint := TStringBuilder.Create;
  try
    oPrint.Append(vSnap.OrdersVersion).Append('|')
      .Append(Length(vSnap.OpenOrders)).Append('|').Append(Length(vSnap.Fills))
      .Append('|');
    if Length(vSnap.Fills) > 0 then
      oPrint.Append(vSnap.Fills[0].TradeId);
    for i := 0 to High(vSnap.Balances) do
      oPrint.Append('|').Append(vSnap.Balances[i].Asset).Append(' ')
        .Append(vSnap.Balances[i].Free.ToString).Append(' ')
        .Append(vSnap.Balances[i].Locked.ToString);
    for i := 0 to High(vSnap.Positions) do
      oPrint.Append('|').Append(vSnap.Positions[i].Symbol).Append(' ')
        .Append(vSnap.Positions[i].Qty.ToString).Append(' ')
        .Append(vSnap.Positions[i].EntryPrice.ToString).Append(' ')
        .Append(vSnap.Positions[i].MarkPrice.ToString).Append(' ')
        .Append(vSnap.Positions[i].LiquidationPrice.ToString).Append(' ')
        .Append(FloatToStr(vSnap.Positions[i].UnrealizedPnL)).Append(' ')
        .Append(FloatToStr(vSnap.Positions[i].Margin)).Append(' ')
        .Append(vSnap.Positions[i].Leverage).Append(' ')
        .Append(Ord(vSnap.Positions[i].MarginMode));
    for i := 0 to High(vSnap.Funding) do
      oPrint.Append('|').Append(vSnap.Funding[i].Symbol).Append(' ')
        .Append(FloatToStr(vSnap.Funding[i].Rate)).Append(' ')
        .Append(vSnap.Funding[i].NextTime).Append(' ')
        .Append(FloatToStr(vSnap.Funding[i].MarkPrice));
    vText := oPrint.ToString;
  finally
    oPrint.Free;
  end;
  if aEntry.HasAccount and (aEntry.LastAccount = vText) then
    Exit;
  aEntry.HasAccount := True;
  aEntry.LastAccount := vText;
  aEntry.Account.Publish(vSnap);
end;

procedure TsgcTraderHub.DoCheckFlat(aEntry: TEntry; aLive: Boolean);
var
  vPositions: TArray<TsgcTraderPosition>;
  oSwap: TDictionary<string, Boolean>;
  vSymbol: string;
  i: Integer;
begin
  vPositions := aEntry.Broker.Positions;
  aEntry.HeldNext.Clear;
  for i := 0 to High(vPositions) do
    if not vPositions[i].Qty.IsZero then
      aEntry.HeldNext.AddOrSetValue(vPositions[i].Symbol, True);
  // a baseline only while not Live or at the first look since it went Live
  if aLive and aEntry.FlatLive then
    for vSymbol in aEntry.Held.Keys do
      if not aEntry.HeldNext.ContainsKey(vSymbol) then
        DoCancelReduceOnly(aEntry, vSymbol);
  oSwap := aEntry.Held;
  aEntry.Held := aEntry.HeldNext;
  aEntry.HeldNext := oSwap;
  aEntry.FlatLive := aLive;
end;

procedure TsgcTraderHub.DoCancelReduceOnly(aEntry: TEntry;
  const aSymbol: string);
var
  vOpen: TArray<TsgcTraderOrder>;
  vCount, i: Integer;
begin
  // an order the broker canceled itself is final or pending cancel: skipped
  vOpen := aEntry.Broker.Orders.OpenOrders;
  vCount := 0;
  for i := 0 to High(vOpen) do
    if vOpen[i].ReduceOnly and (vOpen[i].Symbol = aSymbol) and
      (vOpen[i].Status in [tosPendingNew, tosNew, tosPartiallyFilled]) then
    begin
      // straight to the broker, not CancelOrder: also while trading is locked
      aEntry.Broker.CancelOrder(vOpen[i].ClientOrderId);
      Inc(vCount);
    end;
  if vCount > 0 then
    sgcTraderLog.Info('Hub', 'position flat: cancelled %d reduce only ' +
      'orders of %s (%s)', [vCount, aSymbol, aEntry.Key]);
end;

procedure TsgcTraderHub.DoWakePump;
begin
  // called by the engine threads of the brokers (OnEventsReady)
  FWake.SetEvent;
end;

function TsgcTraderHub.PumpRounds: Integer;
begin
  Result := TInterlocked.CompareExchange(FPumpRounds, 0, 0);
end;

function TsgcTraderHub.BrokerCount: Integer;
begin
  Result := FEntries.Count;
end;

function TsgcTraderHub.BrokerKeys: TArray<string>;
var
  i: Integer;
begin
  SetLength(Result, FEntries.Count);
  for i := 0 to FEntries.Count - 1 do
    Result[i] := FEntries[i].Key;
end;

function TsgcTraderHub.Capabilities(const aBrokerKey: string)
  : TsgcTraderBrokerCapabilities;
var
  oEntry: TEntry;
begin
  oEntry := DoFindEntry(aBrokerKey);
  if oEntry = nil then
    Result := []
  else
    Result := oEntry.Broker.Capabilities;
end;

function TsgcTraderHub.TryGetInstrument(const aBrokerKey, aSymbol: string;
  out aInstrument: TsgcTraderInstrument): Boolean;
var
  oEntry: TEntry;
begin
  oEntry := DoFindEntry(aBrokerKey);
  Result := (oEntry <> nil) and oEntry.Broker.Instruments.TryGet
    (oEntry.Broker.BrokerId, aSymbol, aInstrument);
  if not Result then
    aInstrument := Default (TsgcTraderInstrument);
end;

function TsgcTraderHub.TryReadInstrumentSymbols(const aBrokerKey: string;
  var aVersion: Int64; out aSymbols: TArray<string>): Boolean;
var
  oEntry: TEntry;
  vVersion: Int64;
begin
  aSymbols := nil;
  oEntry := DoFindEntry(aBrokerKey);
  if (oEntry = nil) or (oEntry.Broker.Instruments.Version = aVersion) then
    Exit(False);
  aSymbols := oEntry.Broker.Instruments.Symbols(oEntry.Broker.BrokerId,
    vVersion);
  aVersion := vVersion;
  Result := True;
end;

function TsgcTraderHub.TryReadStatus(const aBrokerKey: string;
  var aVersion: Int64; out aStatus: TsgcTraderHubStatus): Boolean;
var
  oEntry: TEntry;
begin
  oEntry := DoFindEntry(aBrokerKey);
  if oEntry = nil then
  begin
    aStatus := Default (TsgcTraderHubStatus);
    Exit(False);
  end;
  Result := oEntry.Status.TryRead(aVersion, aStatus);
end;

function TsgcTraderHub.TryReadAccount(const aBrokerKey: string;
  var aVersion: Int64; out aAccount: TsgcTraderHubAccount): Boolean;
var
  oEntry: TEntry;
begin
  oEntry := DoFindEntry(aBrokerKey);
  if oEntry = nil then
  begin
    aAccount := Default (TsgcTraderHubAccount);
    Exit(False);
  end;
  Result := oEntry.Account.TryRead(aVersion, aAccount);
end;

function TsgcTraderHub.Subscribe(const aBrokerKey, aSymbol: string;
  aStream: TsgcTraderStream; aInterval: TsgcTraderInterval): Integer;
var
  oEntry: TEntry;
  oStore: TStore;
  vKey, vHow: string;
  vFirst, vForwarded: Boolean;
begin
  Result := 0;
  vFirst := False;
  vForwarded := False;
  oEntry := DoFindEntry(aBrokerKey);
  if (oEntry = nil) or (aSymbol = '') then
  begin
    sgcTraderLog.Warn('Hub', 'subscribe refused: broker "%s", symbol "%s"',
      [aBrokerKey, aSymbol]);
    Exit;
  end;
  if aStream <> stCandles then
    aInterval := ti1m;
  vKey := DoStoreKey(oEntry, aSymbol, aStream, aInterval);
  FLock.Enter;
  try
    if not FStores.TryGetValue(vKey, oStore) then
    begin
      oStore := TStore.Create(oEntry, aSymbol, aStream, aInterval);
      FStoreList.Add(oStore);
      FStores.Add(vKey, oStore);
    end;
    Inc(oStore.RefCount);
    if oStore.RefCount = 1 then
    begin
      vFirst := True;
      oStore.Refresh := True;
      FRefreshPending := True;
      if FStarted then
      begin
        oEntry.Broker.Subscribe(aSymbol, [aStream], aInterval);
        vForwarded := True;
      end;
    end;
    Inc(FNextHandle);
    Result := FNextHandle;
    FHandles.Add(Result, oStore);
  finally
    FLock.Leave;
  end;
  if vFirst then
  begin
    if vForwarded then
      vHow := 'sent to the broker'
    else
      vHow := 'kept until Start';
    sgcTraderLog.Info('Hub', 'subscribe %s %s %s %s: %s',
      [oEntry.Key, aSymbol, GetEnumName(TypeInfo(TsgcTraderStream), Ord(aStream)
      ), GetEnumName(TypeInfo(TsgcTraderInterval), Ord(aInterval)), vHow]);
  end;
end;

function TsgcTraderHub.Unsubscribe(aHandle: Integer): Boolean;
var
  oStore: TStore;
begin
  FLock.Enter;
  try
    Result := FHandles.TryGetValue(aHandle, oStore);
    if Result then
    begin
      FHandles.Remove(aHandle);
      Dec(oStore.RefCount);
      if (oStore.RefCount = 0) and FStarted then
        oStore.Entry.Broker.Unsubscribe(oStore.Symbol, [oStore.Stream],
          oStore.Interval);
    end;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderHub.SubscriptionCount(const aBrokerKey: string): Integer;
var
  oEntry: TEntry;
  i: Integer;
begin
  Result := 0;
  oEntry := nil;
  if aBrokerKey <> '' then
  begin
    oEntry := DoFindEntry(aBrokerKey);
    if oEntry = nil then
      Exit;
  end;
  FLock.Enter;
  try
    if oEntry = nil then
      Result := FHandles.Count
    else
      // one handle per reference of a store
      for i := 0 to FStoreList.Count - 1 do
        if FStoreList[i].Entry = oEntry then
          Inc(Result, FStoreList[i].RefCount);
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderHub.TryReadBook(aHandle: Integer; var aVersion: Int64;
  out aBook: TsgcTraderHubBook): Boolean;
var
  oStore: TStore;
begin
  oStore := DoGetStore(aHandle, stBook);
  if oStore = nil then
  begin
    aBook := Default (TsgcTraderHubBook);
    Exit(False);
  end;
  Result := oStore.Book.TryRead(aVersion, aBook);
end;

function TsgcTraderHub.TryReadTrades(aHandle: Integer; var aVersion: Int64;
  out aTrades: TsgcTraderHubTrades): Boolean;
var
  oStore: TStore;
begin
  oStore := DoGetStore(aHandle, stTrades);
  if oStore = nil then
  begin
    aTrades := Default (TsgcTraderHubTrades);
    Exit(False);
  end;
  Result := oStore.Trades.TryRead(aVersion, aTrades);
end;

function TsgcTraderHub.TryReadTicker(aHandle: Integer; var aVersion: Int64;
  out aTicker: TsgcTraderHubTicker): Boolean;
var
  oStore: TStore;
begin
  oStore := DoGetStore(aHandle, stTicker);
  if oStore = nil then
  begin
    aTicker := Default (TsgcTraderHubTicker);
    Exit(False);
  end;
  Result := oStore.Ticker.TryRead(aVersion, aTicker);
end;

function TsgcTraderHub.TryReadCandles(aHandle: Integer; var aVersion: Int64;
  out aCandles: TsgcTraderHubCandles): Boolean;
var
  oStore: TStore;
begin
  oStore := DoGetStore(aHandle, stCandles);
  if oStore = nil then
  begin
    aCandles := Default (TsgcTraderHubCandles);
    Exit(False);
  end;
  Result := oStore.Candles.TryRead(aVersion, aCandles);
end;

function TsgcTraderHub.CandleSeries(aHandle: Integer): TsgcTraderCandleSeries;
var
  oStore: TStore;
begin
  oStore := DoGetStore(aHandle, stCandles);
  if oStore = nil then
    Result := nil
  else
    Result := oStore.Entry.Broker.Candles(oStore.Symbol, oStore.Interval);
end;

function TsgcTraderHub.RequestCandles(aHandle: Integer; aEndTime: Int64;
  aCount: Integer): Boolean;
var
  oStore: TStore;
begin
  oStore := DoGetStore(aHandle, stCandles);
  Result := oStore <> nil;
  if Result then
    oStore.Entry.Broker.RequestCandles(oStore.Symbol, oStore.Interval,
      aEndTime, aCount);
end;

function TsgcTraderHub.DoCheckTrading(aEntry: TEntry; const aKey: string;
  out aResult: TsgcTraderHubResult): Boolean;
var
  oSession: TsgcTraderSession;
begin
  Result := False;
  if aEntry = nil then
  begin
    aResult := DoRefuse(hrUnknownBroker, 'unknown broker ' + aKey);
    Exit;
  end;
  oSession := aEntry.Broker.Session;
  if (oSession.State <> tssLive) or not oSession.TradingAllowed then
  begin
    aResult := DoRefuse(hrNotLive, Format('session %s: %s',
      [CS_SESSION_NAMES[oSession.State], oSession.BlockReason]));
    Exit;
  end;
  aResult := DoRefuse(hrNone, '');
  Result := True;
end;

function TsgcTraderHub.DoPositionQty(aEntry: TEntry; const aSymbol: string)
  : TsgcTraderDecimal;
var
  vPositions: TArray<TsgcTraderPosition>;
  i: Integer;
begin
  vPositions := aEntry.Broker.Positions;
  for i := 0 to High(vPositions) do
    if vPositions[i].Symbol = aSymbol then
      Exit(vPositions[i].Qty);
  Result := TsgcTraderDecimal.Zero;
end;

function TsgcTraderHub.DoReferencePrice(aEntry: TEntry; const aSymbol: string;
  const aInstrument: TsgcTraderInstrument): TsgcTraderDecimal;
var
  oBook: TsgcTraderOrderBook;
  vFunding: TsgcTraderFunding;
  vTicker: TsgcTraderTicker;
  vBid, vAsk: TsgcTraderBookLevel;
  vStep: Double;
begin
  // as the broker does: mark, then mid, then last
  Result := TsgcTraderDecimal.Zero;
  vStep := aInstrument.PriceTick.ToDouble;
  if vStep <= 0 then
    Exit;
  if aEntry.Broker.TryGetFunding(aSymbol, vFunding) and (vFunding.MarkPrice > 0)
  then
    Exit(TsgcTraderDecimal.FromTicks(Round(vFunding.MarkPrice / vStep),
      aInstrument.PriceTick));
  oBook := aEntry.Broker.Book(aSymbol);
  if (oBook <> nil) and oBook.BestBid(vBid) and oBook.BestAsk(vAsk) then
    Exit(TsgcTraderDecimal.FromTicks((vBid.PriceTicks + vAsk.PriceTicks) div 2,
      aInstrument.PriceTick));
  if aEntry.Broker.TryGetTicker(aSymbol, vTicker) and (vTicker.Last > 0) then
    Result := TsgcTraderDecimal.FromTicks(Round(vTicker.Last / vStep),
      aInstrument.PriceTick);
end;

function TsgcTraderHub.DoRiskCheck(aEntry: TEntry;
  const aOrder: TsgcTraderOrder; aConfirmed: Boolean;
  out aResult: TsgcTraderHubResult): Boolean;
var
  oBroker: TsgcTraderBroker;
  vCtx: TsgcTraderRiskContext;
  vLimits: TsgcTraderRiskLimits;
  vRisk: TsgcTraderRiskResult;
  vKind: TsgcTraderOrderKind;
begin
  Result := False;
  oBroker := aEntry.Broker;
  if oBroker.Risk.IsLocked then
  begin
    aResult := DoRefuse(hrLocked, 'trading is locked');
    Exit;
  end;
  vCtx := Default (TsgcTraderRiskContext);
  if not oBroker.Instruments.TryGet(oBroker.BrokerId, aOrder.Symbol,
    vCtx.Instrument) then
  begin
    aResult := DoRefuse(hrUnknownSymbol, 'unknown symbol ' + aOrder.Symbol);
    Exit;
  end;
  // ... an empty set: the instrument does not report its order types
  vKind := sgcTraderOrderKindOf(aOrder);
  if (vCtx.Instrument.OrderKinds <> []) and
    not(vKind in vCtx.Instrument.OrderKinds) then
  begin
    aResult := DoRefuse(hrNoCapability,
      Format('%s orders are not supported for %s on %s',
      [sgcTraderOrderKindName(vKind), aOrder.Symbol, aEntry.Key]));
    Exit;
  end;
  vCtx.ReferencePrice := DoReferencePrice(aEntry, aOrder.Symbol,
    vCtx.Instrument);
  vCtx.PositionQty := DoPositionQty(aEntry, aOrder.Symbol);
  vCtx.IsConfirmed := aConfirmed;
  // the limits of the broker; the lock is checked above
  vLimits := oBroker.Risk.Limits;
  vLimits.TradingLocked := False;
  aEntry.PreRisk.Limits := vLimits;
  vRisk := aEntry.PreRisk.Check(aOrder, vCtx);
  case vRisk.Code of
    rcBlock:
      aResult := DoRefuse(hrRisk, vRisk.Reason);
    rcConfirm:
      aResult := DoRefuse(hrConfirm, vRisk.Reason);
  else
    aResult := DoRefuse(hrNone, '');
    Result := True;
  end;
end;

function TsgcTraderHub.PlaceOrder(const aBrokerKey: string;
  const aOrder: TsgcTraderOrder; aConfirmed: Boolean): TsgcTraderHubResult;
var
  oEntry: TEntry;
begin
  oEntry := DoFindEntry(aBrokerKey);
  if DoCheckTrading(oEntry, aBrokerKey, Result) and
    DoRiskCheck(oEntry, aOrder, aConfirmed, Result) then
    Result.ClientOrderId := oEntry.Broker.PlaceOrder(aOrder, aConfirmed);
end;

function TsgcTraderHub.AmendOrder(const aBrokerKey, aClientOrderId: string;
  const aNewPrice, aNewQty: TsgcTraderDecimal; aConfirmed: Boolean)
  : TsgcTraderHubResult;
var
  oEntry: TEntry;
  vOrder: TsgcTraderOrder;
begin
  oEntry := DoFindEntry(aBrokerKey);
  if not DoCheckTrading(oEntry, aBrokerKey, Result) then
    Exit;
  if not oEntry.Broker.Orders.TryGetByClientId(aClientOrderId, vOrder) or
    sgcTraderIsFinal(vOrder.Status) then
    Exit(DoRefuse(hrUnknownOrder, 'unknown or final order ' + aClientOrderId));
  vOrder.Price := aNewPrice;
  vOrder.Qty := aNewQty;
  if DoRiskCheck(oEntry, vOrder, aConfirmed, Result) then
    Result.ClientOrderId := oEntry.Broker.AmendOrder(aClientOrderId,
      aNewPrice, aNewQty);
end;

function TsgcTraderHub.CancelOrder(const aBrokerKey, aClientOrderId: string)
  : TsgcTraderHubResult;
var
  oEntry: TEntry;
  vOrder: TsgcTraderOrder;
begin
  oEntry := DoFindEntry(aBrokerKey);
  if not DoCheckTrading(oEntry, aBrokerKey, Result) then
    Exit;
  if not oEntry.Broker.Orders.TryGetByClientId(aClientOrderId, vOrder) or
    sgcTraderIsFinal(vOrder.Status) then
    Exit(DoRefuse(hrUnknownOrder, 'unknown or final order ' + aClientOrderId));
  oEntry.Broker.CancelOrder(aClientOrderId);
  Result.ClientOrderId := aClientOrderId;
end;

function TsgcTraderHub.CancelAll(const aBrokerKey: string;
  const aSymbol: string): TsgcTraderHubResult;
var
  oEntry: TEntry;
begin
  oEntry := DoFindEntry(aBrokerKey);
  if DoCheckTrading(oEntry, aBrokerKey, Result) then
    oEntry.Broker.CancelAll(aSymbol);
end;

function TsgcTraderHub.ClosePosition(const aBrokerKey, aSymbol: string;
  aConfirmed: Boolean): TsgcTraderHubResult;
var
  oEntry: TEntry;
  vQty: TsgcTraderDecimal;
  vOrder: TsgcTraderOrder;
begin
  oEntry := DoFindEntry(aBrokerKey);
  if not DoCheckTrading(oEntry, aBrokerKey, Result) then
    Exit;
  vQty := DoPositionQty(oEntry, aSymbol);
  if vQty.IsZero then
    Exit(DoRefuse(hrNoPosition, 'no position in ' + aSymbol));
  vOrder := Default (TsgcTraderOrder);
  vOrder.Symbol := aSymbol;
  if vQty.Sign > 0 then
    vOrder.Side := tsSell
  else
    vOrder.Side := tsBuy;
  vOrder.OrderType := totMarket;
  vOrder.Qty := vQty.Abs;
  vOrder.ReduceOnly := True;
  if DoRiskCheck(oEntry, vOrder, aConfirmed, Result) then
    Result.ClientOrderId := oEntry.Broker.PlaceOrder(vOrder, aConfirmed);
end;

function TsgcTraderHub.SetLeverage(const aBrokerKey, aSymbol: string;
  aLeverage: Integer): TsgcTraderHubResult;
var
  oEntry: TEntry;
  vInstrument: TsgcTraderInstrument;
begin
  oEntry := DoFindEntry(aBrokerKey);
  if not DoCheckTrading(oEntry, aBrokerKey, Result) then
    Exit;
  if not(bcLeverage in oEntry.Broker.Capabilities) then
    Exit(DoRefuse(hrNoCapability, 'no leverage on ' + aBrokerKey));
  if not oEntry.Broker.Instruments.TryGet(oEntry.Broker.BrokerId, aSymbol,
    vInstrument) then
    Exit(DoRefuse(hrUnknownSymbol, 'unknown symbol ' + aSymbol));
  if (aLeverage < 1) or ((vInstrument.MaxLeverage > 0) and
    (aLeverage > vInstrument.MaxLeverage)) then
    Exit(DoRefuse(hrInvalid, Format('leverage %d out of range', [aLeverage])));
  oEntry.Broker.SetLeverage(aSymbol, aLeverage);
end;

function TsgcTraderHub.SetMarginMode(const aBrokerKey, aSymbol: string;
  aMode: TsgcTraderMarginMode): TsgcTraderHubResult;
var
  oEntry: TEntry;
  vInstrument: TsgcTraderInstrument;
begin
  oEntry := DoFindEntry(aBrokerKey);
  if not DoCheckTrading(oEntry, aBrokerKey, Result) then
    Exit;
  if not(bcMarginMode in oEntry.Broker.Capabilities) then
    Exit(DoRefuse(hrNoCapability, 'no margin mode on ' + aBrokerKey));
  if not oEntry.Broker.Instruments.TryGet(oEntry.Broker.BrokerId, aSymbol,
    vInstrument) then
    Exit(DoRefuse(hrUnknownSymbol, 'unknown symbol ' + aSymbol));
  oEntry.Broker.SetMarginMode(aSymbol, aMode);
end;

function TsgcTraderHub.KillSwitch(const aBrokerKey: string)
  : TsgcTraderHubResult;
var
  oEntry: TEntry;
  i: Integer;
begin
  Result := DoRefuse(hrNone, '');
  if aBrokerKey = '' then
  begin
    for i := 0 to FEntries.Count - 1 do
    begin
      FEntries[i].Broker.Risk.LockTrading;
      FEntries[i].Broker.KillSwitch;
    end;
    Exit;
  end;
  oEntry := DoFindEntry(aBrokerKey);
  if oEntry = nil then
    Exit(DoRefuse(hrUnknownBroker, 'unknown broker ' + aBrokerKey));
  // locked here at once, also while the broker is not started
  oEntry.Broker.Risk.LockTrading;
  oEntry.Broker.KillSwitch;
end;

function TsgcTraderHub.UnlockTrading(const aBrokerKey: string;
  aConfirmed: Boolean): TsgcTraderHubResult;
var
  oEntry: TEntry;
begin
  oEntry := DoFindEntry(aBrokerKey);
  if not DoCheckTrading(oEntry, aBrokerKey, Result) then
    Exit;
  if not oEntry.Broker.Risk.IsLocked then
    Exit(DoRefuse(hrInvalid, 'trading is not locked on ' + oEntry.Key));
  if not aConfirmed then
    Exit(DoRefuse(hrConfirm, 'unlock trading on ' + oEntry.Key));
  oEntry.Broker.Risk.UnlockTrading;
  sgcTraderLog.Info('Session', oEntry.Key + ' trading unlocked by the user');
  // the pump publishes the status with TradingLocked False
  if FWake <> nil then
    FWake.SetEvent;
end;

procedure TsgcTraderHub.SetLinkSymbol(aColor: TsgcTraderLinkColor;
  const aBrokerKey, aSymbol: string);
begin
  if aColor = tlcNone then
    Exit;
  if SameText(FLinks[aColor].BrokerKey, aBrokerKey) and
    (FLinks[aColor].Symbol = aSymbol) then
    Exit;
  FLinks[aColor].BrokerKey := LowerCase(aBrokerKey);
  FLinks[aColor].Symbol := aSymbol;
  Inc(FLinks[aColor].Version);
end;

function TsgcTraderHub.GetLink(aColor: TsgcTraderLinkColor): TsgcTraderHubLink;
begin
  if aColor = tlcNone then
    Result := Default (TsgcTraderHubLink)
  else
    Result := FLinks[aColor];
end;

procedure TsgcTraderHub.SetActiveBroker(const aBrokerKey: string);
begin
  if (DoFindEntry(aBrokerKey) = nil) or SameText(FActiveBroker, aBrokerKey) then
    Exit;
  FActiveBroker := LowerCase(aBrokerKey);
  Inc(FActiveBrokerVersion);
end;

function TsgcTraderHub.ActiveBroker: string;
var
  i: Integer;
begin
  Result := FActiveBroker;
  if Result <> '' then
    Exit;
  for i := 0 to FEntries.Count - 1 do
    if SameText(Copy(FEntries[i].Key, 1, 6), 'paper:') then
      Exit(FEntries[i].Key);
  if FEntries.Count > 0 then
    Result := FEntries[0].Key;
end;

function TsgcTraderHub.DrainNotices(var aItems: TArray<TsgcTraderHubNotice>;
  aMax: Integer): Integer;
begin
  Result := FNotices.Drain(aItems, aMax);
end;

end.
