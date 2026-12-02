{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Broker_Paper;

{$I sgcVer.inc}
{ Built in paper trading broker: live market data of a source broker (any
  adapter, public only, no keys) and a simulated venue for the private side,
  so "Paper on Binance" is used like any other broker.

  Market data: market data tap of the base (see sgcTrader_Broker, "Market
  data tap"). Start sets Source.MarketTap := Self and starts the source
  after the paper engine. The source engine forwards every normalized public
  item into the paper engine as commands: instruments (re-keyed to the paper
  BrokerId), trades, tickers, candles, funding, the public channel state,
  liveness and a full copy of every changed book once per source batch.
  The paper broker keeps its own stores and events, so Book, Candles,
  TryGetTicker, RecentTrades, Positions and Balances read like any broker
  and the base code (risk reference price, staleness, coalescing) works
  unchanged. Chosen over proxying the source stores because the accessors
  stay non virtual, the events reach the UI through one queue, and the
  matching sees every trade in source order on its own engine thread with
  no shared mutable state. Subscribe and RequestCandles are forwarded to
  the source; every symbol with an order also keeps its own book, trades
  and ticker subscription so matching never misses data.

  Private side: the simulator is the "venue" of the adapter. DoConnectPrivate
  loads the state file and reports connected and ready; the base reconcile
  (DoReconcile, answered at once from the simulated state) moves the session
  to Live once the source public channel is up, and RiskGuard and the
  OrderManager are used as with any adapter: acks, updates, fills and rejects
  come back through ApplyOrderAck, ApplyOrderUpdate, ApplyFill and
  ApplyOrderReject on the engine worker. Amend uses the cancel and replace
  path of the base (no bcAmend, the queue position is not kept); cancel,
  cancel all and the kill switch run through the base.

  Matching (engine worker, deterministic with the broker time source)
  - Market: walks the current book (asks for a buy, bids for a sell) and
  fills one VWAP fill across the levels; a book thinner than the order
  fills partially and the remainder is canceled (IOC). Rejected when the
  book is not valid. Taker fee.
  - Limit: a buy at or above the best ask (a sell at or below the best bid)
  fills at once as taker walking the levels up to the limit; the rest
  rests (GTC) or is canceled (IOC). FOK fills completely at once or is
  canceled. Post only is rejected when it would cross. A resting limit
  fills on a public trade as maker at the limit price: a trade through the
  price fills the whole remainder, a trade at the price fills at most the
  trade quantity.
  - Stops on the trade price: stop buy at trade >= stop, stop sell at
  trade <= stop, take profit the other way round. Stop market then runs as
  a market order (at the trade price when there is no book), stop limit as
  a limit order.
  - Reduce only (perpetuals only): rejected when there is nothing to reduce,
  fills are clipped to the position and the order is canceled once the
  position is gone.
  - Fees in the quote (settle) asset: fee = notional * rate, rounded half
  away from zero to 8 decimals; rates per market kind in Settings.
  Averages (AvgFillPrice, VWAP, entry price) are rounded half even to 8
  decimals.

  Balances: one wallet per asset. Free = wallet - locked, locked = the
  reserves of the open orders plus the isolated margin of the positions.
  Spot buy reserves qty * price * (1 + taker fee) of the quote (limit price,
  stop price for stop market), spot sell reserves the base quantity, a
  perpetual order reserves price * taker fee per unit plus price / leverage
  when it can open a position (nothing for reduce only). The reserve is
  recomputed from the remaining quantity after every fill (rounded up to 8
  decimals) and released when the order ends. A market order is rejected
  when the walked cost does not fit the free balance.

  Perpetuals (linear, settled in the quote asset): one way positions,
  leverage per symbol (Settings.DefaultLeverage until SetLeverage), isolated
  margin only (cross margin needs an account wide liquidation model, about
  twice the scope, so it is left out). Entry price is the size weighted
  average; a reduce realizes closeQty * (fillPrice - entry) (sign of the
  position) into the wallet; a fill larger than the position flips it at
  the fill price. Margin = |qty| * entry / leverage. Mark price = the source
  funding mark price when present, else the last trade. Unrealized PnL =
  qty * (mark - entry).
  - Liquidation price (isolated, maintenance margin rate m):
  long  L = entry * (1 - 1 / lev) / (1 - m) = entry * (lev - 1) / (lev * (1 - m))
  short L = entry * (1 + 1 / lev) / (1 + m) = entry * (lev + 1) / (lev * (1 + m))
  rounded to the price tick against the trader (long up, short down); a
  long at 1x has none. When the mark reaches L the position is closed and
  its whole isolated margin is lost (bekInfo), as on the venues.
  - Funding: with a funding record from the source, every funding time
  (its NextTime, else every 8 h on the UTC 00/08/16 grid) the position
  pays qty * mark * rate (a long pays a positive rate, a short receives it),
  rounded to 8 decimals, reported as bekInfo.

  Persistence: Settings.StateFile (empty = none), one JSON object with
  "schema" (1), "nextOrderId", "nextTradeId" and the arrays "balances"
  (asset, total), "positions" (symbol, asset, qty, entry, margin),
  "leverage" (symbol, leverage), "funding" (symbol, rate, mark, due,
  paid), "orders" (the open orders plus notional, triggered, lockAsset,
  lockUnit, lock), "history" (the last 200 final orders) and "fills"
  (the last 500 fills); decimals are exact strings and enums
  sgcTraderEnumToStr names.Saved
  after a change once Settings.SaveDebounceMs passed(housekeeping tick),
  at Stop and at Reset, written to < file>.tmp, flushed and
  renamed over the file(MoveFileEx).Loaded when the private side connects;
  a file that cannot be read gives a clean account, is kept as < file>.bad and
  raises a bekError.the restored history and
  fills are replayed into the OrderManager after the first reconcile.Reset
  (any thread)cancels every order, closes every position without PnL,
  restores the starting balances and saves at once;
  the order and trade id counters keep counting.

  Threads: Create, Destroy, Start and Stop on the owner thread like any broker;
  Settings is set before Start; Reset and every base command from any thread;
  everything else runs on the paper engine worker.the source is owned and
  freed with the broker. }

interface

uses System.SysUtils, System.Classes, System.Math, System.JSON,
  System.IOUtils, System.Generics.Collections, Winapi.Windows,
  // sgc
  sgcTrader_Decimal, sgcTrader_Types, sgcTrader_OrderBook, sgcTrader_Candles,
  sgcTrader_Clock, sgcTrader_Broker, sgcTrader_Log;

const
  CS_SGCTRADER_PAPER_ID = 'paper';
  CS_SGCTRADER_PAPER_FUNDING_MS = 28800000;
  CS_SGCTRADER_PAPER_SCALE = 8;
  CS_SGCTRADER_PAPER_SAVE_MS = 500;
  CS_SGCTRADER_PAPER_HISTORY = 200;
  CS_SGCTRADER_PAPER_FILLS = 500;
  CS_SGCTRADER_PAPER_SCHEMA = 1;

type
  { fees are fractions (0.001 = 0.1%); StartBalances use Free as the amount }
  TsgcTraderPaperSettings = record
    SpotMakerFee: TsgcTraderDecimal;
    SpotTakerFee: TsgcTraderDecimal;
    PerpMakerFee: TsgcTraderDecimal;
    PerpTakerFee: TsgcTraderDecimal;
    MaintenanceMarginRate: TsgcTraderDecimal;
    DefaultLeverage: Integer;
    StartBalances: TArray<TsgcTraderBalance>;
    StateFile: string;
    SaveDebounceMs: Int64;
    { spot 0.1% / 0.1%, perpetuals 0.02% maker / 0.05% taker, maintenance
      0.5%, leverage 10, 10000 USDT, no state file, 500 ms }
    class function CreateDefault: TsgcTraderPaperSettings; static;
  end;

  TsgcTraderBroker_Paper = class(TsgcTraderBroker)
  private type
    TSimOrder = record
      order: TsgcTraderOrder;
      notional: TsgcTraderDecimal;
      triggered: Boolean;
      lockAsset: string;
      lockUnit: TsgcTraderDecimal;
      lock: TsgcTraderDecimal;
    end;

    TSimPosition = record
      Asset: string;
      Qty: TsgcTraderDecimal;
      Entry: TsgcTraderDecimal;
      Margin: TsgcTraderDecimal;
    end;

    TFundingState = record
      Rate: TsgcTraderDecimal;
      Mark: TsgcTraderDecimal;
      Due: Int64;
      Paid: Int64;
    end;
  private
    FSource: TsgcTraderBroker;
    FSettings: TsgcTraderPaperSettings;
    // engine worker only
    FOpen: TDictionary<string, TSimOrder>;
    FOpenIds: TList<string>;
    FFinal: TList<TsgcTraderOrder>;
    FFills: TList<TsgcTraderFill>;
    FWallet: TDictionary<string, TsgcTraderDecimal>;
    FSimPositions: TDictionary<string, TSimPosition>;
    FLeverage: TDictionary<string, Integer>;
    FLast: TDictionary<string, TsgcTraderDecimal>;
    FFunding: TDictionary<string, TFundingState>;
    FHeld: TDictionary<string, Boolean>;
    FForwarded: TDictionary<string, Boolean>;
    FNextOrderId: Int64;
    FNextTradeId: Int64;
    FDirtySince: Int64;
    FRestored: Boolean;
    function DoNow: Int64;
    function DoInstrument(const aSymbol: string;
      out aInstrument: TsgcTraderInstrument): Boolean;
    function DoSettleAsset(const aInstrument: TsgcTraderInstrument): string;
    function DoFeeRate(const aInstrument: TsgcTraderInstrument; aMaker: Boolean)
      : TsgcTraderDecimal;
    function DoLeverageOf(const aSymbol: string): Integer;
    function DoWalletOf(const aAsset: string): TsgcTraderDecimal;
    procedure DoAddWallet(const aAsset: string;
      const aDelta: TsgcTraderDecimal);
    function DoLockedOf(const aAsset: string): TsgcTraderDecimal;
    function DoFreeOf(const aAsset: string): TsgcTraderDecimal;
    function DoMarkOf(const aSymbol: string): TsgcTraderDecimal;
    function DoReducible(const aSymbol: string; aSide: TsgcTraderSide)
      : TsgcTraderDecimal;
    function DoWantQty(const aSim: TSimOrder;
      const aInstrument: TsgcTraderInstrument): TsgcTraderDecimal;
    function DoBookSide(const aSymbol: string; aBuy: Boolean;
      out aLevels: TsgcTraderBookLevels): Boolean;
    procedure DoWalk(const aLevels: TsgcTraderBookLevels;
      const aInstrument: TsgcTraderInstrument; aBuy, aHasLimit: Boolean;
      const aLimit, aWant: TsgcTraderDecimal;
      out aQty, aNotional: TsgcTraderDecimal);
    function DoLiquidationPrice(const aPosition: TSimPosition;
      aLeverage: Integer; const aTick: TsgcTraderDecimal): TsgcTraderDecimal;
    function DoPositionRecord(const aSymbol: string;
      out aPosition: TsgcTraderPosition): Boolean;
    procedure DoPublishPosition(const aSymbol: string);
    procedure DoPublishBalances;
    procedure DoChanged;
    procedure DoHold(const aSymbol: string);
    function DoForwardKey(const aSymbol: string; aStream: TsgcTraderStream;
      aInterval: TsgcTraderInterval): string;
    function DoValidate(const aOrder: TsgcTraderOrder;
      const aInstrument: TsgcTraderInstrument): string;
    function DoInsufficient(const aInstrument: TsgcTraderInstrument): string;
    function DoLockUnit(const aOrder: TsgcTraderOrder;
      const aInstrument: TsgcTraderInstrument; out aAsset: string)
      : TsgcTraderDecimal;
    function DoAffordable(const aSim: TSimOrder;
      const aInstrument: TsgcTraderInstrument;
      const aQty, aNotional: TsgcTraderDecimal): Boolean;
    procedure DoStore(const aSim: TSimOrder);
    procedure DoFinish(var aSim: TSimOrder; aStatus: TsgcTraderOrderStatus);
    procedure DoPerpFill(const aSymbol: string;
      const aInstrument: TsgcTraderInstrument; aSide: TsgcTraderSide;
      const aQty, aPrice, aNotional: TsgcTraderDecimal);
    procedure DoExecute(var aSim: TSimOrder;
      const aInstrument: TsgcTraderInstrument;
      const aQty, aNotional: TsgcTraderDecimal; aMaker: Boolean);
    procedure DoRunMarket(var aSim: TSimOrder;
      const aInstrument: TsgcTraderInstrument;
      const aFallback: TsgcTraderDecimal);
    procedure DoRunLimit(var aSim: TSimOrder;
      const aInstrument: TsgcTraderInstrument);
    function DoTriggered(const aOrder: TsgcTraderOrder;
      const aPrice: TsgcTraderDecimal): Boolean;
    procedure DoMatchTrade(const aTrade: TsgcTraderTrade);
    procedure DoCheckLiquidation(const aSymbol: string);
    procedure DoCheckFunding(const aSymbol: string);
    procedure DoResetState;
    procedure DoResetCmd;
    procedure DoReadState(aRoot: TJSONObject);
    procedure DoSave;
    procedure DoTrySave;
    procedure DoLoad;
    procedure DoDrainSource;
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
    procedure DoQueryOrder(const aOrder: TsgcTraderOrder); override;
    procedure DoSetLeverage(const aSymbol: string; aLeverage: Integer);
      override;
    procedure DoResyncBook(const aSymbol: string); override;
    function DoPublicKeepAliveMs: Int64; override;
    procedure DoTapTrade(const aTrade: TsgcTraderTrade); override;
    procedure DoTapFunding(const aFunding: TsgcTraderFunding); override;
    procedure DoTick; override;
  public
    { aSource: any adapter, owned (freed with the paper broker), started and
      stopped by it without credentials. BrokerId is 'paper.' + the source
      BrokerId; spot and perpetual capabilities follow the source. }
    constructor Create(aSource: TsgcTraderBroker;
      const aTimeSource: TsgcTraderTimeSource = nil);
    destructor Destroy; override;
    { market, limit, limit maker, stops and take profits: no trailing stop }
    function SupportedOrderKinds: TsgcTraderOrderKinds; override;
    procedure Start; override;
    procedure Stop; override;
    { any thread: cancels every order, closes every position, restores the
      starting balances and saves the state }
    procedure Reset;
    property source: TsgcTraderBroker read FSource;
    { set before Start }
    property Settings: TsgcTraderPaperSettings read FSettings write FSettings;
  end;

implementation

const
  CS_STOPS = [totStopMarket, totStopLimit, totTakeProfitMarket,
    totTakeProfitLimit];
  CS_LIMITS = [totLimit, totStopLimit, totTakeProfitLimit];

  { exact decimal helpers }

function DoDec(aMantissa: Int64; aScale: Integer = 0): TsgcTraderDecimal;
begin
  Result := TsgcTraderDecimal.Create(aMantissa, aScale);
end;

function DoNorm(const a: TsgcTraderDecimal): TsgcTraderDecimal;
var
  vMantissa: Int64;
  vScale: Integer;
begin
  vMantissa := a.Mantissa;
  vScale := a.Scale;
  while (vScale > 0) and (vMantissa mod 10 = 0) do
  begin
    vMantissa := vMantissa div 10;
    Dec(vScale);
  end;
  if vMantissa = 0 then
    vScale := 0;
  Result := TsgcTraderDecimal.Create(vMantissa, vScale);
end;

{ drops the last digit, half to even }
procedure DoDropDigit(var aMantissa: Int64);
var
  q, r: Int64;
begin
  q := aMantissa div 10;
  r := System.Abs(aMantissa mod 10);
  if (r > 5) or ((r = 5) and Odd(q)) then
  begin
    if aMantissa < 0 then
      Dec(q)
    else
      Inc(q);
  end;
  aMantissa := q;
end;

function DoMul(const a, B: TsgcTraderDecimal): TsgcTraderDecimal;
var
  vA, vB: TsgcTraderDecimal;
  vMantissa: Int64;
  vScale: Integer;
begin
  vA := DoNorm(a);
  vB := DoNorm(B);
  if (vA.Mantissa = 0) or (vB.Mantissa = 0) then
    Exit(TsgcTraderDecimal.Zero);
  if System.Abs(vA.Mantissa) > High(Int64) div System.Abs(vB.Mantissa) then
    raise EsgcTraderBroker.Create('Paper: decimal overflow');
  vMantissa := vA.Mantissa * vB.Mantissa;
  vScale := vA.Scale + vB.Scale;
  while vScale > 18 do
  begin
    DoDropDigit(vMantissa);
    Dec(vScale);
  end;
  Result := DoNorm(TsgcTraderDecimal.Create(vMantissa, vScale));
end;

{ A / B rounded half even to aScale decimals }
function DoDiv(const a, B: TsgcTraderDecimal; aScale: Integer)
  : TsgcTraderDecimal;
var
  vA, vB: TsgcTraderDecimal;
  x, y, q, r: Int64;
  k, vExtra, i: Integer;
  vNeg: Boolean;
begin
  vA := DoNorm(a);
  vB := DoNorm(B);
  if vB.Mantissa = 0 then
    raise EsgcTraderBroker.Create('Paper: division by zero');
  if vA.Mantissa = 0 then
    Exit(TsgcTraderDecimal.Zero);
  vNeg := (vA.Mantissa < 0) <> (vB.Mantissa < 0);
  x := System.Abs(vA.Mantissa);
  y := System.Abs(vB.Mantissa);
  k := aScale + vB.Scale - vA.Scale;
  vExtra := 0;
  if k < 0 then
  begin
    vExtra := -k;
    k := 0;
  end;
  q := x div y;
  r := x mod y;
  for i := 1 to k do
  begin
    if q > (High(Int64) - 9) div 10 then
      raise EsgcTraderBroker.Create('Paper: decimal overflow');
    r := r * 10;
    q := q * 10 + r div y;
    r := r mod y;
  end;
  if (r > y - r) or ((r = y - r) and Odd(q)) then
    Inc(q);
  for i := 1 to vExtra do
    DoDropDigit(q);
  if vNeg then
    q := -q;
  Result := DoNorm(TsgcTraderDecimal.Create(q, aScale));
end;

function DoRoundTo(const a: TsgcTraderDecimal; aScale: Integer;
  aMode: TsgcTraderRoundMode): TsgcTraderDecimal;
begin
  if a.Scale <= aScale then
    Exit(DoNorm(a));
  Result := DoNorm(a.RoundToStep(TsgcTraderDecimal.Create(1, aScale), aMode));
end;

function DoMin(const a, B: TsgcTraderDecimal): TsgcTraderDecimal;
begin
  if a < B then
    Result := a
  else
    Result := B;
end;

function DoFromDouble(aValue: Double; aDigits: Integer): TsgcTraderDecimal;
begin
  Result := TsgcTraderDecimal.Zero;
  if (aValue = 0) or IsNan(aValue) or IsInfinite(aValue) then
    Exit;
  if TsgcTraderDecimal.TryParse(FloatToStrF(aValue, ffFixed, 18, aDigits,
    TFormatSettings.Invariant), Result) then
    Result := DoNorm(Result)
  else
    Result := TsgcTraderDecimal.Zero;
end;

{ JSON helpers }

function DoOrderToJSON(const aOrder: TsgcTraderOrder): TJSONObject;
begin
  Result := TJSONObject.Create;
  Result.AddPair('cid', aOrder.ClientOrderId);
  Result.AddPair('exid', aOrder.ExchangeOrderId);
  Result.AddPair('symbol', aOrder.Symbol);
  Result.AddPair('side', sgcTraderEnumToStr(aOrder.side));
  Result.AddPair('type', sgcTraderEnumToStr(aOrder.OrderType));
  Result.AddPair('tif', sgcTraderEnumToStr(aOrder.TimeInForce));
  Result.AddPair('price', aOrder.Price.ToString);
  Result.AddPair('stop', aOrder.StopPrice.ToString);
  Result.AddPair('qty', aOrder.Qty.ToString);
  Result.AddPair('filled', aOrder.FilledQty.ToString);
  Result.AddPair('avg', aOrder.AvgFillPrice.ToString);
  Result.AddPair('reduceOnly', TJSONBool.Create(aOrder.ReduceOnly));
  Result.AddPair('status', sgcTraderEnumToStr(aOrder.Status));
  Result.AddPair('created', TJSONNumber.Create(aOrder.CreateTime));
  Result.AddPair('updated', TJSONNumber.Create(aOrder.UpdateTime));
end;

procedure DoBadEnum(const aName: string);
begin
  raise EsgcTraderBroker.Create('Invalid ' + aName);
end;

function DoJSONToOrder(aValue: TJSONValue): TsgcTraderOrder;
begin
  Result := Default (TsgcTraderOrder);
  Result.ClientOrderId := aValue.GetValue<string>('cid');
  Result.ExchangeOrderId := aValue.GetValue<string>('exid');
  Result.Symbol := aValue.GetValue<string>('symbol');
  if not sgcTraderTryStrToEnum(aValue.GetValue<string>('side'), Result.side)
  then
    DoBadEnum('side');
  if not sgcTraderTryStrToEnum(aValue.GetValue<string>('type'), Result.OrderType)
  then
    DoBadEnum('type');
  if not sgcTraderTryStrToEnum(aValue.GetValue<string>('tif'),
    Result.TimeInForce) then
    DoBadEnum('tif');
  Result.Price := TsgcTraderDecimal.Parse(aValue.GetValue<string>('price'));
  Result.StopPrice := TsgcTraderDecimal.Parse(aValue.GetValue<string>('stop'));
  Result.Qty := TsgcTraderDecimal.Parse(aValue.GetValue<string>('qty'));
  Result.FilledQty := TsgcTraderDecimal.Parse
    (aValue.GetValue<string>('filled'));
  Result.AvgFillPrice := TsgcTraderDecimal.Parse
    (aValue.GetValue<string>('avg'));
  Result.ReduceOnly := aValue.GetValue<Boolean>('reduceOnly');
  if not sgcTraderTryStrToEnum(aValue.GetValue<string>('status'), Result.Status)
  then
    DoBadEnum('status');
  Result.CreateTime := aValue.GetValue<Int64>('created');
  Result.UpdateTime := aValue.GetValue<Int64>('updated');
end;

{ TsgcTraderPaperSettings }

class function TsgcTraderPaperSettings.CreateDefault: TsgcTraderPaperSettings;
var
  vBalance: TsgcTraderBalance;
begin
  Result := Default (TsgcTraderPaperSettings);
  Result.SpotMakerFee := TsgcTraderDecimal.Parse('0.001');
  Result.SpotTakerFee := TsgcTraderDecimal.Parse('0.001');
  Result.PerpMakerFee := TsgcTraderDecimal.Parse('0.0002');
  Result.PerpTakerFee := TsgcTraderDecimal.Parse('0.0005');
  Result.MaintenanceMarginRate := TsgcTraderDecimal.Parse('0.005');
  Result.DefaultLeverage := 10;
  vBalance := Default (TsgcTraderBalance);
  vBalance.Asset := 'USDT';
  vBalance.Free := TsgcTraderDecimal.Parse('10000');
  vBalance.Locked := TsgcTraderDecimal.Zero;
  Result.StartBalances := [vBalance];
  Result.StateFile := '';
  Result.SaveDebounceMs := CS_SGCTRADER_PAPER_SAVE_MS;
end;

{ TsgcTraderBroker_Paper }

constructor TsgcTraderBroker_Paper.Create(aSource: TsgcTraderBroker;
  const aTimeSource: TsgcTraderTimeSource);
var
  vCaps: TsgcTraderBrokerCapabilities;
begin
  if aSource = nil then
    raise EsgcTraderBroker.Create
      ('The paper broker needs a market data source');
  inherited Create(CS_SGCTRADER_PAPER_ID + '.' + aSource.BrokerId,
    aSource.Profile, aTimeSource);
  FSource := aSource;
  vCaps := aSource.Capabilities * [bcSpot, bcLinearPerp];
  if bcLinearPerp in vCaps then
    Include(vCaps, bcLeverage);
  SetCapabilities(vCaps, 36);
  RestThreads := 0;
  FSettings := TsgcTraderPaperSettings.CreateDefault;
  FOpen := TDictionary<string, TSimOrder>.Create;
  FOpenIds := TList<string>.Create;
  FFinal := TList<TsgcTraderOrder>.Create;
  FFills := TList<TsgcTraderFill>.Create;
  FWallet := TDictionary<string, TsgcTraderDecimal>.Create;
  FSimPositions := TDictionary<string, TSimPosition>.Create;
  FLeverage := TDictionary<string, Integer>.Create;
  FLast := TDictionary<string, TsgcTraderDecimal>.Create;
  FFunding := TDictionary<string, TFundingState>.Create;
  FHeld := TDictionary<string, Boolean>.Create;
  FForwarded := TDictionary<string, Boolean>.Create;
  FNextOrderId := 1;
  FNextTradeId := 1;
end;

destructor TsgcTraderBroker_Paper.Destroy;
begin
  Stop;
  FreeAndNil(FSource);
  FForwarded.Free;
  FHeld.Free;
  FFunding.Free;
  FLast.Free;
  FLeverage.Free;
  FSimPositions.Free;
  FWallet.Free;
  FFills.Free;
  FFinal.Free;
  FOpenIds.Free;
  FOpen.Free;
  inherited;
end;

procedure TsgcTraderBroker_Paper.Start;
begin
  if Active then
    Exit;
  HasCredentials := True;
  FSource.HasCredentials := False;
  FSource.MarketTap := Self;
  inherited Start;
  FSource.Start;
end;

procedure TsgcTraderBroker_Paper.Stop;
begin
  if FSource <> nil then
  begin
    FSource.Stop;
    FSource.MarketTap := nil;
  end;
  inherited Stop;
end;

procedure TsgcTraderBroker_Paper.Reset;
begin
  PostCommand(DoResetCmd);
end;

function TsgcTraderBroker_Paper.DoNow: Int64;
begin
  Result := Clock.LocalNow;
end;

function TsgcTraderBroker_Paper.DoInstrument(const aSymbol: string;
  out aInstrument: TsgcTraderInstrument): Boolean;
begin
  Result := Instruments.TryGet(BrokerId, aSymbol, aInstrument);
end;

function TsgcTraderBroker_Paper.DoSettleAsset(const aInstrument
  : TsgcTraderInstrument): string;
begin
  if (aInstrument.Kind = tmkLinearPerp) and (aInstrument.Symbol.Settle <> '')
  then
    Result := aInstrument.Symbol.Settle
  else
    Result := aInstrument.Symbol.Quote;
end;

function TsgcTraderBroker_Paper.SupportedOrderKinds: TsgcTraderOrderKinds;
begin
  Result := [tokMarket, tokLimit, tokLimitMaker, tokStopMarket, tokStopLimit,
    tokTakeProfitMarket, tokTakeProfitLimit];
end;

function TsgcTraderBroker_Paper.DoFeeRate(const aInstrument
  : TsgcTraderInstrument; aMaker: Boolean): TsgcTraderDecimal;
begin
  // the fees of the instrument (venue defaults or account rates), else the
  // paper settings
  if not aInstrument.MakerFeeRate.IsZero or not aInstrument.TakerFeeRate.IsZero
  then
  begin
    if aMaker then
      Result := aInstrument.MakerFeeRate
    else
      Result := aInstrument.TakerFeeRate;
  end
  else if aInstrument.Kind = tmkLinearPerp then
  begin
    if aMaker then
      Result := FSettings.PerpMakerFee
    else
      Result := FSettings.PerpTakerFee;
  end
  else if aMaker then
    Result := FSettings.SpotMakerFee
  else
    Result := FSettings.SpotTakerFee;
end;

function TsgcTraderBroker_Paper.DoLeverageOf(const aSymbol: string): Integer;
begin
  if not FLeverage.TryGetValue(aSymbol, Result) then
    Result := FSettings.DefaultLeverage;
  if Result < 1 then
    Result := 1;
end;

function TsgcTraderBroker_Paper.DoWalletOf(const aAsset: string)
  : TsgcTraderDecimal;
begin
  if not FWallet.TryGetValue(aAsset, Result) then
    Result := TsgcTraderDecimal.Zero;
end;

procedure TsgcTraderBroker_Paper.DoAddWallet(const aAsset: string;
  const aDelta: TsgcTraderDecimal);
begin
  FWallet.AddOrSetValue(aAsset, DoNorm(DoWalletOf(aAsset) + aDelta));
end;

function TsgcTraderBroker_Paper.DoLockedOf(const aAsset: string)
  : TsgcTraderDecimal;
var
  vSim: TSimOrder;
  vPosition: TSimPosition;
begin
  Result := TsgcTraderDecimal.Zero;
  for vSim in FOpen.Values do
    if SameText(vSim.lockAsset, aAsset) then
      Result := Result + vSim.lock;
  for vPosition in FSimPositions.Values do
    if SameText(vPosition.Asset, aAsset) then
      Result := Result + vPosition.Margin;
  Result := DoNorm(Result);
end;

function TsgcTraderBroker_Paper.DoFreeOf(const aAsset: string)
  : TsgcTraderDecimal;
begin
  Result := DoNorm(DoWalletOf(aAsset) - DoLockedOf(aAsset));
end;

function TsgcTraderBroker_Paper.DoMarkOf(const aSymbol: string)
  : TsgcTraderDecimal;
var
  vState: TFundingState;
begin
  if FFunding.TryGetValue(aSymbol, vState) and (vState.Mark.Sign > 0) then
    Exit(vState.Mark);
  if not FLast.TryGetValue(aSymbol, Result) then
    Result := TsgcTraderDecimal.Zero;
end;

function TsgcTraderBroker_Paper.DoReducible(const aSymbol: string;
  aSide: TsgcTraderSide): TsgcTraderDecimal;
var
  vPosition: TSimPosition;
begin
  Result := TsgcTraderDecimal.Zero;
  if FSimPositions.TryGetValue(aSymbol, vPosition) then
    if ((aSide = tsBuy) and (vPosition.Qty.Sign < 0)) or
      ((aSide = tsSell) and (vPosition.Qty.Sign > 0)) then
      Result := vPosition.Qty.Abs;
end;

function TsgcTraderBroker_Paper.DoWantQty(const aSim: TSimOrder;
  const aInstrument: TsgcTraderInstrument): TsgcTraderDecimal;
begin
  Result := DoNorm(aSim.order.Qty - aSim.order.FilledQty);
  if (aInstrument.Kind = tmkLinearPerp) and aSim.order.ReduceOnly then
    Result := DoMin(Result, DoReducible(aSim.order.Symbol, aSim.order.side));
end;

function TsgcTraderBroker_Paper.DoBookSide(const aSymbol: string; aBuy: Boolean;
  out aLevels: TsgcTraderBookLevels): Boolean;
var
  vBook: TsgcTraderOrderBook;
  vBids, vAsks: TsgcTraderBookLevels;
  vVersion: Int64;
begin
  aLevels := nil;
  vBook := Book(aSymbol);
  if (vBook = nil) or not vBook.GetTop(0, vBids, vAsks, vVersion) then
    Exit(False);
  if aBuy then
    aLevels := vAsks
  else
    aLevels := vBids;
  Result := Length(aLevels) > 0;
end;

procedure TsgcTraderBroker_Paper.DoWalk(const aLevels: TsgcTraderBookLevels;
  const aInstrument: TsgcTraderInstrument; aBuy, aHasLimit: Boolean;
  const aLimit, aWant: TsgcTraderDecimal;
  out aQty, aNotional: TsgcTraderDecimal);
var
  i: Integer;
  vPrice, vLevelQty, vTake, vLeft: TsgcTraderDecimal;
begin
  aQty := TsgcTraderDecimal.Zero;
  aNotional := TsgcTraderDecimal.Zero;
  for i := 0 to High(aLevels) do
  begin
    vLeft := aWant - aQty;
    if vLeft.Sign <= 0 then
      Break;
    vPrice := TsgcTraderDecimal.FromTicks(aLevels[i].PriceTicks,
      aInstrument.PriceTick);
    if aHasLimit and ((aBuy and (vPrice > aLimit)) or
      ((not aBuy) and (vPrice < aLimit))) then
      Break;
    vLevelQty := TsgcTraderDecimal.FromTicks(aLevels[i].QtyLots,
      aInstrument.LotStep);
    vTake := DoMin(vLevelQty, vLeft);
    aQty := aQty + vTake;
    aNotional := aNotional + DoMul(vPrice, vTake);
  end;
  aQty := DoNorm(aQty);
  aNotional := DoNorm(aNotional);
end;

function TsgcTraderBroker_Paper.DoLiquidationPrice(const aPosition
  : TSimPosition; aLeverage: Integer; const aTick: TsgcTraderDecimal)
  : TsgcTraderDecimal;
var
  vLev, vOne, vNum, vDen: TsgcTraderDecimal;
begin
  Result := TsgcTraderDecimal.Zero;
  if aPosition.Qty.IsZero or (aPosition.Entry.Sign <= 0) then
    Exit;
  vLev := DoDec(aLeverage);
  vOne := DoDec(1);
  if aPosition.Qty.Sign > 0 then
  begin
    vNum := DoMul(aPosition.Entry, vLev - vOne);
    vDen := DoMul(vLev, vOne - FSettings.MaintenanceMarginRate);
    if (vNum.Sign <= 0) or (vDen.Sign <= 0) then
      Exit;
    Result := DoDiv(vNum, vDen, CS_SGCTRADER_PAPER_SCALE);
    if aTick.Sign > 0 then
      Result := DoNorm(Result.RoundToStep(aTick, trmCeil));
  end
  else
  begin
    vNum := DoMul(aPosition.Entry, vLev + vOne);
    vDen := DoMul(vLev, vOne + FSettings.MaintenanceMarginRate);
    Result := DoDiv(vNum, vDen, CS_SGCTRADER_PAPER_SCALE);
    if aTick.Sign > 0 then
      Result := DoNorm(Result.RoundToStep(aTick, trmFloor));
  end;
end;

function TsgcTraderBroker_Paper.DoPositionRecord(const aSymbol: string;
  out aPosition: TsgcTraderPosition): Boolean;
var
  vSim: TSimPosition;
  vInstrument: TsgcTraderInstrument;
  vMark, vTick: TsgcTraderDecimal;
  vLeverage: Integer;
begin
  aPosition := Default (TsgcTraderPosition);
  aPosition.Symbol := aSymbol;
  aPosition.Qty := TsgcTraderDecimal.Zero;
  if not FSimPositions.TryGetValue(aSymbol, vSim) then
    Exit(False);
  vMark := DoMarkOf(aSymbol);
  vLeverage := DoLeverageOf(aSymbol);
  vTick := TsgcTraderDecimal.Zero;
  if DoInstrument(aSymbol, vInstrument) then
    vTick := vInstrument.PriceTick;
  aPosition.Qty := vSim.Qty;
  aPosition.EntryPrice := vSim.Entry;
  aPosition.MarkPrice := vMark;
  aPosition.LiquidationPrice := DoLiquidationPrice(vSim, vLeverage, vTick);
  if vMark.Sign > 0 then
    aPosition.UnrealizedPnL := DoMul(vSim.Qty, vMark - vSim.Entry).ToDouble;
  aPosition.Margin := vSim.Margin.ToDouble;
  aPosition.leverage := vLeverage;
  aPosition.MarginMode := tmmIsolated;
  aPosition.UpdateTime := DoNow;
  Result := True;
end;

procedure TsgcTraderBroker_Paper.DoPublishPosition(const aSymbol: string);
var
  vPosition: TsgcTraderPosition;
begin
  DoPositionRecord(aSymbol, vPosition);
  ApplyPosition(vPosition);
end;

procedure TsgcTraderBroker_Paper.DoPublishBalances;
var
  vAsset: string;
  vBalance: TsgcTraderBalance;
begin
  for vAsset in FWallet.Keys.ToArray do
  begin
    vBalance.Asset := vAsset;
    vBalance.Locked := DoLockedOf(vAsset);
    vBalance.Free := DoNorm(DoWalletOf(vAsset) - vBalance.Locked);
    ApplyBalance(vBalance);
  end;
end;

procedure TsgcTraderBroker_Paper.DoChanged;
begin
  if FDirtySince = 0 then
    FDirtySince := Max(Int64(1), DoNow);
end;

procedure TsgcTraderBroker_Paper.DoHold(const aSymbol: string);
begin
  if FHeld.ContainsKey(aSymbol) then
    Exit;
  FHeld.Add(aSymbol, True);
  Subscribe(aSymbol, [stBook, stTrades, stTicker]);
end;

function TsgcTraderBroker_Paper.DoForwardKey(const aSymbol: string;
  aStream: TsgcTraderStream; aInterval: TsgcTraderInterval): string;
begin
  Result := aSymbol + '|' + IntToStr(Ord(aStream));
  if aStream = stCandles then
    Result := Result + '|' + IntToStr(Ord(aInterval));
end;

function TsgcTraderBroker_Paper.DoValidate(const aOrder: TsgcTraderOrder;
  const aInstrument: TsgcTraderInstrument): string;
var
  vTicks: Int64;
begin
  Result := '';
  if aInstrument.Status <> tisTrading then
    Exit('Instrument ' + aOrder.Symbol + ' is not trading');
  if aOrder.Qty.Sign <= 0 then
    Exit('Quantity must be positive');
  if (aInstrument.LotStep.Sign > 0) and not aOrder.Qty.TryToTicks
    (aInstrument.LotStep, vTicks) then
    Exit('Quantity ' + aOrder.Qty.ToString + ' is not a multiple of the lot ' +
      aInstrument.LotStep.ToString);
  if (aInstrument.MinQty.Sign > 0) and (aOrder.Qty < aInstrument.MinQty) then
    Exit('Quantity is below the minimum ' + aInstrument.MinQty.ToString);
  if aOrder.OrderType in CS_LIMITS then
  begin
    if aOrder.Price.Sign <= 0 then
      Exit('Limit price required');
    if (aInstrument.PriceTick.Sign > 0) and not aOrder.Price.TryToTicks
      (aInstrument.PriceTick, vTicks) then
      Exit('Price ' + aOrder.Price.ToString + ' is not a multiple of the tick '
        + aInstrument.PriceTick.ToString);
  end;
  if (aOrder.OrderType in CS_STOPS) and (aOrder.StopPrice.Sign <= 0) then
    Exit('Stop price required');
  if (aOrder.TimeInForce = ttfPostOnly) and (aOrder.OrderType <> totLimit) then
    Exit('Post only needs a limit order');
  if aOrder.ReduceOnly and (aInstrument.Kind <> tmkLinearPerp) then
    Exit('Reduce only is for perpetuals');
  if aOrder.ReduceOnly and DoReducible(aOrder.Symbol, aOrder.side).IsZero then
    Exit('Reduce only order would not reduce the position');
end;

function TsgcTraderBroker_Paper.DoInsufficient(const aInstrument
  : TsgcTraderInstrument): string;
begin
  if aInstrument.Kind = tmkLinearPerp then
    Result := 'Insufficient margin'
  else
    Result := 'Insufficient balance';
end;

function TsgcTraderBroker_Paper.DoLockUnit(const aOrder: TsgcTraderOrder;
  const aInstrument: TsgcTraderInstrument; out aAsset: string)
  : TsgcTraderDecimal;
var
  vPrice, vTaker: TsgcTraderDecimal;
begin
  Result := TsgcTraderDecimal.Zero;
  if aOrder.OrderType in CS_LIMITS then
    vPrice := aOrder.Price
  else
    vPrice := aOrder.StopPrice;
  vTaker := DoFeeRate(aInstrument, False);
  if aInstrument.Kind = tmkSpot then
  begin
    if aOrder.side = tsBuy then
    begin
      aAsset := aInstrument.Symbol.Quote;
      Result := DoMul(vPrice, DoDec(1) + vTaker);
    end
    else
    begin
      aAsset := aInstrument.Symbol.base;
      Result := DoDec(1);
    end;
    Exit;
  end;
  aAsset := DoSettleAsset(aInstrument);
  if aOrder.ReduceOnly then
    Exit;
  Result := DoMul(vPrice, vTaker);
  if DoReducible(aOrder.Symbol, aOrder.side) < aOrder.Qty then
    Result := DoNorm(Result + DoDiv(vPrice, DoDec(DoLeverageOf(aOrder.Symbol)),
      CS_SGCTRADER_PAPER_SCALE));
end;

function TsgcTraderBroker_Paper.DoAffordable(const aSim: TSimOrder;
  const aInstrument: TsgcTraderInstrument;
  const aQty, aNotional: TsgcTraderDecimal): Boolean;
var
  vFee, vOwn, vNeed, vOpen: TsgcTraderDecimal;
  vAsset: string;
begin
  vFee := DoRoundTo(DoMul(aNotional, DoFeeRate(aInstrument, False)),
    CS_SGCTRADER_PAPER_SCALE, trmNearest);
  if aInstrument.Kind = tmkSpot then
  begin
    if aSim.order.side = tsBuy then
    begin
      vAsset := aInstrument.Symbol.Quote;
      vNeed := aNotional + vFee;
    end
    else
    begin
      vAsset := aInstrument.Symbol.base;
      vNeed := aQty;
    end;
  end
  else
  begin
    vAsset := DoSettleAsset(aInstrument);
    vOpen := aQty - DoReducible(aSim.order.Symbol, aSim.order.side);
    vNeed := vFee;
    if vOpen.Sign > 0 then
      vNeed := vNeed + DoDiv(DoMul(aNotional, vOpen),
        DoMul(aQty, DoDec(DoLeverageOf(aSim.order.Symbol))),
        CS_SGCTRADER_PAPER_SCALE);
  end;
  vOwn := TsgcTraderDecimal.Zero;
  if SameText(aSim.lockAsset, vAsset) then
    vOwn := aSim.lock;
  Result := DoFreeOf(vAsset) + vOwn >= vNeed;
end;

procedure TsgcTraderBroker_Paper.DoStore(const aSim: TSimOrder);
begin
  FOpen.AddOrSetValue(aSim.order.ClientOrderId, aSim);
  if not FOpenIds.Contains(aSim.order.ClientOrderId) then
    FOpenIds.Add(aSim.order.ClientOrderId);
end;

procedure TsgcTraderBroker_Paper.DoFinish(var aSim: TSimOrder;
  aStatus: TsgcTraderOrderStatus);
begin
  aSim.order.Status := aStatus;
  aSim.order.UpdateTime := DoNow;
  aSim.lock := TsgcTraderDecimal.Zero;
  FOpen.Remove(aSim.order.ClientOrderId);
  FOpenIds.Remove(aSim.order.ClientOrderId);
  FFinal.Add(aSim.order);
  while FFinal.Count > CS_SGCTRADER_PAPER_HISTORY do
    FFinal.Delete(0);
  ApplyOrderUpdate(aSim.order);
  DoChanged;
end;

procedure TsgcTraderBroker_Paper.DoPerpFill(const aSymbol: string;
  const aInstrument: TsgcTraderInstrument; aSide: TsgcTraderSide;
  const aQty, aPrice, aNotional: TsgcTraderDecimal);
var
  vPosition: TSimPosition;
  vSigned, vAbs, vClose, vRealized: TsgcTraderDecimal;
begin
  if not FSimPositions.TryGetValue(aSymbol, vPosition) then
  begin
    vPosition := Default (TSimPosition);
    vPosition.Qty := TsgcTraderDecimal.Zero;
    vPosition.Entry := TsgcTraderDecimal.Zero;
    vPosition.Margin := TsgcTraderDecimal.Zero;
  end;
  vPosition.Asset := DoSettleAsset(aInstrument);
  if aSide = tsBuy then
    vSigned := aQty
  else
    vSigned := -aQty;
  vAbs := vPosition.Qty.Abs;
  if vPosition.Qty.IsZero or (vPosition.Qty.Sign = vSigned.Sign) then
  begin
    vPosition.Entry := DoDiv(DoMul(vAbs, vPosition.Entry) + aNotional,
      vAbs + aQty, CS_SGCTRADER_PAPER_SCALE);
    vPosition.Qty := DoNorm(vPosition.Qty + vSigned);
  end
  else
  begin
    vClose := DoMin(aQty, vAbs);
    vRealized := DoMul(vClose, aPrice - vPosition.Entry);
    if vPosition.Qty.Sign < 0 then
      vRealized := -vRealized;
    DoAddWallet(vPosition.Asset, DoRoundTo(vRealized, CS_SGCTRADER_PAPER_SCALE,
      trmNearest));
    if aQty > vAbs then
    begin
      if aSide = tsBuy then
        vPosition.Qty := DoNorm(aQty - vAbs)
      else
        vPosition.Qty := DoNorm(vAbs - aQty);
      vPosition.Entry := aPrice;
    end
    else
      vPosition.Qty := DoNorm(vPosition.Qty + vSigned);
  end;
  if vPosition.Qty.IsZero then
    FSimPositions.Remove(aSymbol)
  else
  begin
    vPosition.Margin := DoDiv(DoMul(vPosition.Qty.Abs, vPosition.Entry),
      DoDec(DoLeverageOf(aSymbol)), CS_SGCTRADER_PAPER_SCALE);
    FSimPositions.AddOrSetValue(aSymbol, vPosition);
  end;
  DoPublishPosition(aSymbol);
end;

procedure TsgcTraderBroker_Paper.DoExecute(var aSim: TSimOrder;
  const aInstrument: TsgcTraderInstrument;
  const aQty, aNotional: TsgcTraderDecimal; aMaker: Boolean);
var
  vFill: TsgcTraderFill;
  vPrice, vFee: TsgcTraderDecimal;
  vAsset: string;
  vNow: Int64;
begin
  vNow := DoNow;
  vPrice := DoDiv(aNotional, aQty, CS_SGCTRADER_PAPER_SCALE);
  vFee := DoRoundTo(DoMul(aNotional, DoFeeRate(aInstrument, aMaker)),
    CS_SGCTRADER_PAPER_SCALE, trmNearest);
  vAsset := DoSettleAsset(aInstrument);
  if aInstrument.Kind = tmkSpot then
  begin
    if aSim.order.side = tsBuy then
    begin
      DoAddWallet(aInstrument.Symbol.Quote, -(aNotional + vFee));
      DoAddWallet(aInstrument.Symbol.base, aQty);
    end
    else
    begin
      DoAddWallet(aInstrument.Symbol.base, -aQty);
      DoAddWallet(aInstrument.Symbol.Quote, aNotional - vFee);
    end;
  end
  else
  begin
    DoAddWallet(vAsset, -vFee);
    DoPerpFill(aSim.order.Symbol, aInstrument, aSim.order.side, aQty, vPrice,
      aNotional);
  end;
  aSim.order.FilledQty := DoNorm(aSim.order.FilledQty + aQty);
  aSim.notional := DoNorm(aSim.notional + aNotional);
  aSim.order.AvgFillPrice := DoDiv(aSim.notional, aSim.order.FilledQty,
    CS_SGCTRADER_PAPER_SCALE);
  aSim.order.UpdateTime := vNow;
  if aSim.order.FilledQty >= aSim.order.Qty then
    aSim.order.Status := tosFilled
  else
    aSim.order.Status := tosPartiallyFilled;
  aSim.lock := DoRoundTo(DoMul(aSim.order.Qty - aSim.order.FilledQty,
    aSim.lockUnit), CS_SGCTRADER_PAPER_SCALE, trmCeil);
  if FOpen.ContainsKey(aSim.order.ClientOrderId) then
    FOpen[aSim.order.ClientOrderId] := aSim;
  vFill := Default (TsgcTraderFill);
  vFill.TradeId := 'PT' + IntToStr(FNextTradeId);
  Inc(FNextTradeId);
  vFill.ExchangeOrderId := aSim.order.ExchangeOrderId;
  vFill.ClientOrderId := aSim.order.ClientOrderId;
  vFill.Symbol := aSim.order.Symbol;
  vFill.side := aSim.order.side;
  vFill.Price := vPrice;
  vFill.Qty := aQty;
  vFill.Fee := vFee;
  vFill.FeeAsset := vAsset;
  vFill.IsMaker := aMaker;
  vFill.Time := vNow;
  FFills.Add(vFill);
  while FFills.Count > CS_SGCTRADER_PAPER_FILLS do
    FFills.Delete(0);
  ApplyOrderUpdate(aSim.order);
  ApplyFill(vFill);
  DoPublishBalances;
  DoChanged;
end;

procedure TsgcTraderBroker_Paper.DoRunMarket(var aSim: TSimOrder;
  const aInstrument: TsgcTraderInstrument; const aFallback: TsgcTraderDecimal);
var
  vLevels: TsgcTraderBookLevels;
  vWant, vQty, vNotional: TsgcTraderDecimal;
  vBuy: Boolean;
begin
  vBuy := aSim.order.side = tsBuy;
  vWant := DoWantQty(aSim, aInstrument);
  vQty := TsgcTraderDecimal.Zero;
  vNotional := TsgcTraderDecimal.Zero;
  if vWant.Sign > 0 then
  begin
    if DoBookSide(aSim.order.Symbol, vBuy, vLevels) then
      DoWalk(vLevels, aInstrument, vBuy, False, TsgcTraderDecimal.Zero, vWant,
        vQty, vNotional)
    else if aFallback.Sign > 0 then
    begin
      vQty := vWant;
      vNotional := DoMul(vWant, aFallback);
    end;
  end;
  if vQty.Sign > 0 then
  begin
    if not DoAffordable(aSim, aInstrument, vQty, vNotional) then
    begin
      ReportMessage(bekError, aSim.order.Symbol,
        'Paper order ' + aSim.order.ClientOrderId + ' canceled: ' +
        DoInsufficient(aInstrument));
      DoFinish(aSim, tosCanceled);
      Exit;
    end;
    aSim.lockUnit := TsgcTraderDecimal.Zero;
    DoExecute(aSim, aInstrument, vQty, vNotional, False);
  end;
  if aSim.order.FilledQty >= aSim.order.Qty then
    DoFinish(aSim, tosFilled)
  else
    DoFinish(aSim, tosCanceled);
end;

procedure TsgcTraderBroker_Paper.DoRunLimit(var aSim: TSimOrder;
  const aInstrument: TsgcTraderInstrument);
var
  vLevels: TsgcTraderBookLevels;
  vWant, vQty, vNotional: TsgcTraderDecimal;
  vBuy: Boolean;
begin
  vBuy := aSim.order.side = tsBuy;
  vWant := DoWantQty(aSim, aInstrument);
  if aSim.order.ReduceOnly and (vWant.Sign <= 0) then
  begin
    DoFinish(aSim, tosCanceled);
    Exit;
  end;
  vQty := TsgcTraderDecimal.Zero;
  vNotional := TsgcTraderDecimal.Zero;
  if (vWant.Sign > 0) and DoBookSide(aSim.order.Symbol, vBuy, vLevels) then
    DoWalk(vLevels, aInstrument, vBuy, True, aSim.order.Price, vWant, vQty,
      vNotional);
  if (aSim.order.TimeInForce = ttfFOK) and (vQty < vWant) then
  begin
    DoFinish(aSim, tosCanceled);
    Exit;
  end;
  if vQty.Sign > 0 then
    DoExecute(aSim, aInstrument, vQty, vNotional, False);
  if aSim.order.FilledQty >= aSim.order.Qty then
    DoFinish(aSim, tosFilled)
  else if (aSim.order.TimeInForce in [ttfIOC, ttfFOK]) or
    (aSim.order.ReduceOnly and DoWantQty(aSim, aInstrument).IsZero) then
    DoFinish(aSim, tosCanceled)
  else
    DoStore(aSim);
end;

function TsgcTraderBroker_Paper.DoTriggered(const aOrder: TsgcTraderOrder;
  const aPrice: TsgcTraderDecimal): Boolean;
begin
  case aOrder.OrderType of
    totStopMarket, totStopLimit:
      if aOrder.side = tsBuy then
        Result := aPrice >= aOrder.StopPrice
      else
        Result := aPrice <= aOrder.StopPrice;
    totTakeProfitMarket, totTakeProfitLimit:
      if aOrder.side = tsBuy then
        Result := aPrice <= aOrder.StopPrice
      else
        Result := aPrice >= aOrder.StopPrice;
  else
    Result := False;
  end;
end;

procedure TsgcTraderBroker_Paper.DoMatchTrade(const aTrade: TsgcTraderTrade);
var
  vId: string;
  vSim: TSimOrder;
  vInstrument: TsgcTraderInstrument;
  vLimit, vWant: TsgcTraderDecimal;
  vThrough, vAt: Boolean;
begin
  for vId in FOpenIds.ToArray do
  begin
    if not FOpen.TryGetValue(vId, vSim) then
      Continue;
    if (vSim.order.Symbol <> aTrade.Symbol) or
      not DoInstrument(vSim.order.Symbol, vInstrument) then
      Continue;
    if (vSim.order.OrderType in CS_STOPS) and not vSim.triggered then
    begin
      if not DoTriggered(vSim.order, aTrade.Price) then
        Continue;
      vSim.triggered := True;
      DoStore(vSim);
      if vSim.order.OrderType in [totStopMarket, totTakeProfitMarket] then
        DoRunMarket(vSim, vInstrument, aTrade.Price)
      else
        DoRunLimit(vSim, vInstrument);
      Continue;
    end;
    if not(vSim.order.OrderType in CS_LIMITS) then
      Continue;
    vLimit := vSim.order.Price;
    if vSim.order.side = tsBuy then
      vThrough := aTrade.Price < vLimit
    else
      vThrough := aTrade.Price > vLimit;
    vAt := aTrade.Price = vLimit;
    if not(vThrough or vAt) then
      Continue;
    vWant := DoWantQty(vSim, vInstrument);
    if vWant.Sign <= 0 then
    begin
      if vSim.order.ReduceOnly then
        DoFinish(vSim, tosCanceled);
      Continue;
    end;
    if vAt and (vWant > aTrade.Qty) then
      vWant := aTrade.Qty;
    DoExecute(vSim, vInstrument, vWant, DoMul(vWant, vLimit), True);
    if vSim.order.FilledQty >= vSim.order.Qty then
      DoFinish(vSim, tosFilled)
    else if vSim.order.ReduceOnly and DoWantQty(vSim, vInstrument).IsZero then
      DoFinish(vSim, tosCanceled)
    else
      DoStore(vSim);
  end;
end;

procedure TsgcTraderBroker_Paper.DoCheckLiquidation(const aSymbol: string);
var
  vPosition: TSimPosition;
  vInstrument: TsgcTraderInstrument;
  vMark, vLiq, vTick: TsgcTraderDecimal;
  vHit: Boolean;
  vId: string;
  vSim: TSimOrder;
begin
  if not FSimPositions.TryGetValue(aSymbol, vPosition) then
    Exit;
  vMark := DoMarkOf(aSymbol);
  if vMark.Sign <= 0 then
    Exit;
  vTick := TsgcTraderDecimal.Zero;
  if DoInstrument(aSymbol, vInstrument) then
    vTick := vInstrument.PriceTick;
  vLiq := DoLiquidationPrice(vPosition, DoLeverageOf(aSymbol), vTick);
  if vLiq.Sign <= 0 then
    Exit;
  if vPosition.Qty.Sign > 0 then
    vHit := vMark <= vLiq
  else
    vHit := vMark >= vLiq;
  if not vHit then
    Exit;
  DoAddWallet(vPosition.Asset, -vPosition.Margin);
  FSimPositions.Remove(aSymbol);
  for vId in FOpenIds.ToArray do
    if FOpen.TryGetValue(vId, vSim) and vSim.order.ReduceOnly and
      (vSim.order.Symbol = aSymbol) then
      DoFinish(vSim, tosCanceled);
  DoPublishPosition(aSymbol);
  DoPublishBalances;
  ReportMessage(bekInfo, aSymbol, 'Paper liquidation ' + aSymbol + ': ' +
    vPosition.Qty.ToString + ' at mark ' + vMark.ToString +
    ' (liquidation price ' + vLiq.ToString + '), isolated margin ' +
    vPosition.Margin.ToString + ' ' + vPosition.Asset + ' lost');
  DoChanged;
end;

procedure TsgcTraderBroker_Paper.DoCheckFunding(const aSymbol: string);
var
  vState: TFundingState;
  vPosition: TSimPosition;
  vMark, vPay: TsgcTraderDecimal;
begin
  if not FFunding.TryGetValue(aSymbol, vState) then
    Exit;
  if (vState.Due <= 0) or (DoNow < vState.Due) or (vState.Due <= vState.Paid)
  then
    Exit;
  if FSimPositions.TryGetValue(aSymbol, vPosition) and not vState.Rate.IsZero
  then
  begin
    vMark := DoMarkOf(aSymbol);
    if vMark.Sign > 0 then
    begin
      vPay := DoRoundTo(DoMul(DoMul(vPosition.Qty, vMark), vState.Rate),
        CS_SGCTRADER_PAPER_SCALE, trmNearest);
      DoAddWallet(vPosition.Asset, -vPay);
      DoPublishBalances;
      ReportMessage(bekInfo, aSymbol, 'Paper funding ' + aSymbol + ': ' +
        DoNorm(TsgcTraderDecimal.Zero - vPay).ToString + ' ' + vPosition.Asset);
    end;
  end;
  vState.Paid := vState.Due;
  vState.Due := vState.Due + CS_SGCTRADER_PAPER_FUNDING_MS;
  FFunding.AddOrSetValue(aSymbol, vState);
  DoChanged;
end;

procedure TsgcTraderBroker_Paper.DoTapTrade(const aTrade: TsgcTraderTrade);
begin
  FLast.AddOrSetValue(aTrade.Symbol, aTrade.Price);
  DoMatchTrade(aTrade);
  if FSimPositions.ContainsKey(aTrade.Symbol) then
  begin
    DoPublishPosition(aTrade.Symbol);
    DoCheckLiquidation(aTrade.Symbol);
  end;
  DoCheckFunding(aTrade.Symbol);
end;

procedure TsgcTraderBroker_Paper.DoTapFunding(const aFunding
  : TsgcTraderFunding);
var
  vState: TFundingState;
begin
  if not FFunding.TryGetValue(aFunding.Symbol, vState) then
    vState := Default (TFundingState);
  vState.Rate := DoFromDouble(aFunding.Rate, 10);
  if aFunding.MarkPrice > 0 then
    vState.Mark := DoFromDouble(aFunding.MarkPrice, 8);
  if (aFunding.NextTime > 0) and (aFunding.NextTime > vState.Paid) then
    vState.Due := aFunding.NextTime
  else if vState.Due <= vState.Paid then
    vState.Due := (DoNow div CS_SGCTRADER_PAPER_FUNDING_MS + 1) *
      CS_SGCTRADER_PAPER_FUNDING_MS;
  FFunding.AddOrSetValue(aFunding.Symbol, vState);
  if FSimPositions.ContainsKey(aFunding.Symbol) then
  begin
    DoPublishPosition(aFunding.Symbol);
    DoCheckLiquidation(aFunding.Symbol);
  end;
  DoCheckFunding(aFunding.Symbol);
end;

procedure TsgcTraderBroker_Paper.DoTick;
var
  vSymbol: string;
begin
  DoDrainSource;
  for vSymbol in FFunding.Keys.ToArray do
    DoCheckFunding(vSymbol);
  if (FDirtySince > 0) and (DoNow - FDirtySince >= FSettings.SaveDebounceMs)
  then
    DoTrySave;
end;

procedure TsgcTraderBroker_Paper.DoDrainSource;
var
  vEvents: TArray<TsgcTraderBrokerEvent>;
  i, n: Integer;
begin
  n := FSource.DrainEvents(vEvents, 256);
  // ... errors are forwarded as events; info only goes to the app log,
  // because the hub turns every bekInfo event into a toast (the rotation
  // lines of the source would pop up every day)
  for i := 0 to n - 1 do
    case vEvents[i].Kind of
      bekError:
        ReportMessage(bekError, vEvents[i].Symbol,
          'Market data ' + FSource.BrokerId + ': ' + vEvents[i].Text);
      bekInfo:
        sgcTraderLog.Info('Paper',
          sgcTraderRedact('Market data ' + FSource.BrokerId + ': ' +
          vEvents[i].Text));
    end;
end;

{ adapter methods }

procedure TsgcTraderBroker_Paper.DoConnectPublic;
begin
  // the public channel state comes from the source through the tap
end;

procedure TsgcTraderBroker_Paper.DoConnectPrivate;
var
  vId, vSymbol: string;
  vSim: TSimOrder;
begin
  DoLoad;
  for vId in FOpenIds do
    if FOpen.TryGetValue(vId, vSim) then
      DoHold(vSim.order.Symbol);
  for vSymbol in FSimPositions.Keys.ToArray do
    DoHold(vSymbol);
  NotifyPrivateConnected;
  NotifyPrivateReady;
end;

procedure TsgcTraderBroker_Paper.DoDisconnect;
begin
  if FDirtySince > 0 then
    DoTrySave;
end;

procedure TsgcTraderBroker_Paper.DoSubscribe(const aSymbol: string;
  aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vStream: TsgcTraderStream;
  vNew: TsgcTraderStreams;
  vKey: string;
begin
  vNew := [];
  for vStream := Low(TsgcTraderStream) to High(TsgcTraderStream) do
  begin
    if not(vStream in aStreams) then
      Continue;
    vKey := DoForwardKey(aSymbol, vStream, aInterval);
    if not FForwarded.ContainsKey(vKey) then
    begin
      FForwarded.Add(vKey, True);
      Include(vNew, vStream);
    end;
  end;
  if vNew <> [] then
    FSource.Subscribe(aSymbol, vNew, aInterval);
end;

procedure TsgcTraderBroker_Paper.DoUnsubscribe(const aSymbol: string;
  aStreams: TsgcTraderStreams; aInterval: TsgcTraderInterval);
var
  vStream: TsgcTraderStream;
  vGone: TsgcTraderStreams;
  vKey: string;
begin
  vGone := [];
  for vStream := Low(TsgcTraderStream) to High(TsgcTraderStream) do
  begin
    if not(vStream in aStreams) then
      Continue;
    vKey := DoForwardKey(aSymbol, vStream, aInterval);
    if FForwarded.ContainsKey(vKey) then
    begin
      FForwarded.Remove(vKey);
      Include(vGone, vStream);
    end;
  end;
  if vGone <> [] then
    FSource.Unsubscribe(aSymbol, vGone, aInterval);
end;

procedure TsgcTraderBroker_Paper.DoHandleMessage(const aChannel, aRaw: string;
  aRecvMs: Int64);
begin
  // no inbound traffic: market data arrives through the tap
end;

function TsgcTraderBroker_Paper.DoCreateRestClient: TObject;
begin
  Result := nil;
end;

procedure TsgcTraderBroker_Paper.DoLoadInstruments;
begin
  // the instruments of the source arrive through the tap
end;

procedure TsgcTraderBroker_Paper.DoRequestCandles(const aSymbol: string;
  aInterval: TsgcTraderInterval; aEndTime: Int64; aCount: Integer);
begin
  FSource.RequestCandles(aSymbol, aInterval, aEndTime, aCount);
end;

procedure TsgcTraderBroker_Paper.DoReconcile(aGeneration: Integer);
var
  vOrders: TArray<TsgcTraderOrder>;
  vPositions: TArray<TsgcTraderPosition>;
  vBalances: TArray<TsgcTraderBalance>;
  vPosition: TsgcTraderPosition;
  vBalance: TsgcTraderBalance;
  vSim: TSimOrder;
  vId, vSymbol, vAsset: string;
  i: Integer;
begin
  vOrders := nil;
  vPositions := nil;
  vBalances := nil;
  for vId in FOpenIds do
    if FOpen.TryGetValue(vId, vSim) then
      vOrders := vOrders + [vSim.order];
  for vSymbol in FSimPositions.Keys.ToArray do
    if DoPositionRecord(vSymbol, vPosition) then
      vPositions := vPositions + [vPosition];
  for vAsset in FWallet.Keys.ToArray do
  begin
    vBalance.Asset := vAsset;
    vBalance.Locked := DoLockedOf(vAsset);
    vBalance.Free := DoNorm(DoWalletOf(vAsset) - vBalance.Locked);
    vBalances := vBalances + [vBalance];
  end;
  CompleteReconcile(aGeneration, True, vOrders, vPositions, vBalances);
  if FRestored then
    Exit;
  FRestored := True;
  for i := 0 to FFinal.Count - 1 do
    ApplyOrderUpdate(FFinal[i]);
  for i := 0 to FFills.Count - 1 do
    ApplyFill(FFills[i]);
end;

procedure TsgcTraderBroker_Paper.DoSendOrder(const aOrder: TsgcTraderOrder);
var
  vSim: TSimOrder;
  vInstrument: TsgcTraderInstrument;
  vReason, vAsset: string;
  vLevels: TsgcTraderBookLevels;
  vBuy: Boolean;
  vPrice, vQty, vNotional: TsgcTraderDecimal;
  vNow: Int64;
begin
  if not DoInstrument(aOrder.Symbol, vInstrument) then
  begin
    ApplyOrderReject(aOrder.ClientOrderId, 'Unknown instrument ' +
      aOrder.Symbol);
    Exit;
  end;
  DoHold(aOrder.Symbol);
  vSim := Default (TSimOrder);
  vSim.order := aOrder;
  vSim.order.FilledQty := TsgcTraderDecimal.Zero;
  vSim.order.AvgFillPrice := TsgcTraderDecimal.Zero;
  vSim.notional := TsgcTraderDecimal.Zero;
  vSim.lockUnit := TsgcTraderDecimal.Zero;
  vSim.lock := TsgcTraderDecimal.Zero;
  vBuy := aOrder.side = tsBuy;
  vReason := DoValidate(aOrder, vInstrument);
  if (vReason = '') and (aOrder.OrderType = totLimit) and
    (aOrder.TimeInForce = ttfPostOnly) and DoBookSide(aOrder.Symbol, vBuy,
    vLevels) then
  begin
    vPrice := TsgcTraderDecimal.FromTicks(vLevels[0].PriceTicks,
      vInstrument.PriceTick);
    if (vBuy and (aOrder.Price >= vPrice)) or
      ((not vBuy) and (aOrder.Price <= vPrice)) then
      vReason := 'Post only order would cross the book';
  end;
  if (vReason = '') and (aOrder.OrderType = totMarket) then
  begin
    if not DoBookSide(aOrder.Symbol, vBuy, vLevels) then
      vReason := 'No order book for ' + aOrder.Symbol
    else
    begin
      DoWalk(vLevels, vInstrument, vBuy, False, TsgcTraderDecimal.Zero,
        DoWantQty(vSim, vInstrument), vQty, vNotional);
      if vQty.IsZero then
        vReason := 'No liquidity for ' + aOrder.Symbol
      else if not DoAffordable(vSim, vInstrument, vQty, vNotional) then
        vReason := DoInsufficient(vInstrument);
    end;
  end;
  if (vReason = '') and (aOrder.OrderType <> totMarket) then
  begin
    vSim.lockUnit := DoLockUnit(aOrder, vInstrument, vAsset);
    vSim.lockAsset := vAsset;
    vSim.lock := DoRoundTo(DoMul(aOrder.Qty, vSim.lockUnit),
      CS_SGCTRADER_PAPER_SCALE, trmCeil);
    if vSim.lock > DoFreeOf(vAsset) then
      vReason := DoInsufficient(vInstrument);
  end;
  if vReason <> '' then
  begin
    ApplyOrderReject(aOrder.ClientOrderId, vReason);
    Exit;
  end;
  vNow := DoNow;
  vSim.order.ExchangeOrderId := 'P' + IntToStr(FNextOrderId);
  Inc(FNextOrderId);
  vSim.order.Status := tosNew;
  if vSim.order.CreateTime = 0 then
    vSim.order.CreateTime := vNow;
  vSim.order.UpdateTime := vNow;
  ApplyOrderAck(aOrder.ClientOrderId, vSim.order.ExchangeOrderId, vNow);
  DoChanged;
  if aOrder.OrderType = totMarket then
    DoRunMarket(vSim, vInstrument, TsgcTraderDecimal.Zero)
  else
  begin
    DoStore(vSim);
    if aOrder.OrderType = totLimit then
      DoRunLimit(vSim, vInstrument);
  end;
  DoPublishBalances;
end;

procedure TsgcTraderBroker_Paper.DoSendCancel(const aOrder: TsgcTraderOrder);
var
  vSim: TSimOrder;
begin
  if not FOpen.TryGetValue(aOrder.ClientOrderId, vSim) then
  begin
    ApplyCancelReject(aOrder.ClientOrderId, 'Order is not open');
    Exit;
  end;
  DoFinish(vSim, tosCanceled);
  DoPublishBalances;
end;

procedure TsgcTraderBroker_Paper.DoQueryOrder(const aOrder: TsgcTraderOrder);
var
  vSim: TSimOrder;
  i: Integer;
begin
  if FOpen.TryGetValue(aOrder.ClientOrderId, vSim) then
  begin
    ApplyOrderUpdate(vSim.order);
    Exit;
  end;
  for i := FFinal.Count - 1 downto 0 do
    if FFinal[i].ClientOrderId = aOrder.ClientOrderId then
    begin
      ApplyOrderUpdate(FFinal[i]);
      Exit;
    end;
  ApplyOrderReject(aOrder.ClientOrderId, 'Unknown order');
end;

procedure TsgcTraderBroker_Paper.DoSetLeverage(const aSymbol: string;
  aLeverage: Integer);
var
  vInstrument: TsgcTraderInstrument;
  vPosition: TSimPosition;
  vMargin: TsgcTraderDecimal;
begin
  if not DoInstrument(aSymbol, vInstrument) or
    (vInstrument.Kind <> tmkLinearPerp) then
    raise EsgcTraderBroker.Create('Leverage is only for perpetuals: ' +
      aSymbol);
  if (aLeverage < 1) or ((vInstrument.MaxLeverage > 0) and
    (aLeverage > vInstrument.MaxLeverage)) then
    raise EsgcTraderBroker.CreateFmt('Leverage %d is out of range for %s',
      [aLeverage, aSymbol]);
  if FSimPositions.TryGetValue(aSymbol, vPosition) then
  begin
    vMargin := DoDiv(DoMul(vPosition.Qty.Abs, vPosition.Entry),
      DoDec(aLeverage), CS_SGCTRADER_PAPER_SCALE);
    if vMargin - vPosition.Margin > DoFreeOf(vPosition.Asset) then
      raise EsgcTraderBroker.Create('Insufficient margin for leverage ' +
        IntToStr(aLeverage));
    vPosition.Margin := vMargin;
    FSimPositions.AddOrSetValue(aSymbol, vPosition);
  end;
  FLeverage.AddOrSetValue(aSymbol, aLeverage);
  if FSimPositions.ContainsKey(aSymbol) then
    DoPublishPosition(aSymbol);
  DoPublishBalances;
  DoChanged;
end;

procedure TsgcTraderBroker_Paper.DoResyncBook(const aSymbol: string);
begin
  // the books are copies of the source books, the source resyncs them
end;

{ state }

procedure TsgcTraderBroker_Paper.DoResetState;
var
  i: Integer;
begin
  FOpen.Clear;
  FOpenIds.Clear;
  FFinal.Clear;
  FFills.Clear;
  FWallet.Clear;
  FSimPositions.Clear;
  FLeverage.Clear;
  FFunding.Clear;
  for i := 0 to High(FSettings.StartBalances) do
    DoAddWallet(FSettings.StartBalances[i].Asset,
      FSettings.StartBalances[i].Free);
end;

procedure TsgcTraderBroker_Paper.DoResetCmd;
var
  vId, vSymbol, vAsset: string;
  vSim: TSimOrder;
  vSymbols, vAssets: TArray<string>;
  vBalance: TsgcTraderBalance;
begin
  for vId in FOpenIds.ToArray do
    if FOpen.TryGetValue(vId, vSim) then
      DoFinish(vSim, tosCanceled);
  vSymbols := FSimPositions.Keys.ToArray;
  vAssets := FWallet.Keys.ToArray;
  DoResetState;
  for vSymbol in vSymbols do
    DoPublishPosition(vSymbol);
  for vAsset in vAssets do
    if not FWallet.ContainsKey(vAsset) then
    begin
      vBalance.Asset := vAsset;
      vBalance.Free := TsgcTraderDecimal.Zero;
      vBalance.Locked := TsgcTraderDecimal.Zero;
      ApplyBalance(vBalance);
    end;
  DoPublishBalances;
  FDirtySince := Max(Int64(1), DoNow);
  DoTrySave;
  ReportMessage(bekInfo, '', 'Paper account reset');
end;

procedure TsgcTraderBroker_Paper.DoReadState(aRoot: TJSONObject);
var
  vItem: TJSONValue;
  vSim: TSimOrder;
  vPosition: TSimPosition;
  vState: TFundingState;
  vFill: TsgcTraderFill;
begin
  if aRoot.GetValue<Integer>('schema') <> CS_SGCTRADER_PAPER_SCHEMA then
    raise EsgcTraderBroker.Create('Unknown schema');
  FNextOrderId := aRoot.GetValue<Int64>('nextOrderId');
  FNextTradeId := aRoot.GetValue<Int64>('nextTradeId');
  FWallet.Clear;
  for vItem in aRoot.GetValue<TJSONArray>('balances') do
    FWallet.AddOrSetValue(vItem.GetValue<string>('asset'),
      TsgcTraderDecimal.Parse(vItem.GetValue<string>('total')));
  for vItem in aRoot.GetValue<TJSONArray>('positions') do
  begin
    vPosition.Asset := vItem.GetValue<string>('asset');
    vPosition.Qty := TsgcTraderDecimal.Parse(vItem.GetValue<string>('qty'));
    vPosition.Entry := TsgcTraderDecimal.Parse(vItem.GetValue<string>('entry'));
    vPosition.Margin := TsgcTraderDecimal.Parse
      (vItem.GetValue<string>('margin'));
    FSimPositions.AddOrSetValue(vItem.GetValue<string>('symbol'), vPosition);
  end;
  for vItem in aRoot.GetValue<TJSONArray>('leverage') do
    FLeverage.AddOrSetValue(vItem.GetValue<string>('symbol'),
      vItem.GetValue<Integer>('leverage'));
  for vItem in aRoot.GetValue<TJSONArray>('funding') do
  begin
    vState.Rate := TsgcTraderDecimal.Parse(vItem.GetValue<string>('rate'));
    vState.Mark := TsgcTraderDecimal.Parse(vItem.GetValue<string>('mark'));
    vState.Due := vItem.GetValue<Int64>('due');
    vState.Paid := vItem.GetValue<Int64>('paid');
    FFunding.AddOrSetValue(vItem.GetValue<string>('symbol'), vState);
  end;
  for vItem in aRoot.GetValue<TJSONArray>('orders') do
  begin
    vSim.order := DoJSONToOrder(vItem);
    vSim.notional := TsgcTraderDecimal.Parse
      (vItem.GetValue<string>('notional'));
    vSim.triggered := vItem.GetValue<Boolean>('triggered');
    vSim.lockAsset := vItem.GetValue<string>('lockAsset');
    vSim.lockUnit := TsgcTraderDecimal.Parse
      (vItem.GetValue<string>('lockUnit'));
    vSim.lock := TsgcTraderDecimal.Parse(vItem.GetValue<string>('lock'));
    DoStore(vSim);
  end;
  for vItem in aRoot.GetValue<TJSONArray>('history') do
    FFinal.Add(DoJSONToOrder(vItem));
  for vItem in aRoot.GetValue<TJSONArray>('fills') do
  begin
    vFill := Default (TsgcTraderFill);
    vFill.TradeId := vItem.GetValue<string>('tradeId');
    vFill.ExchangeOrderId := vItem.GetValue<string>('exid');
    vFill.ClientOrderId := vItem.GetValue<string>('cid');
    vFill.Symbol := vItem.GetValue<string>('symbol');
    if not sgcTraderTryStrToEnum(vItem.GetValue<string>('side'), vFill.side)
    then
      DoBadEnum('side');
    vFill.Price := TsgcTraderDecimal.Parse(vItem.GetValue<string>('price'));
    vFill.Qty := TsgcTraderDecimal.Parse(vItem.GetValue<string>('qty'));
    vFill.Fee := TsgcTraderDecimal.Parse(vItem.GetValue<string>('fee'));
    vFill.FeeAsset := vItem.GetValue<string>('feeAsset');
    vFill.IsMaker := vItem.GetValue<Boolean>('maker');
    vFill.Time := vItem.GetValue<Int64>('time');
    FFills.Add(vFill);
  end;
end;

procedure TsgcTraderBroker_Paper.DoSave;
var
  vRoot, vObj: TJSONObject;
  vArray: TJSONArray;
  vText, vFile, vTmp, vDir, vId: string;
  vBytes: TBytes;
  vStream: TFileStream;
  vAsset: TPair<string, TsgcTraderDecimal>;
  vPosition: TPair<string, TSimPosition>;
  vLeverage: TPair<string, Integer>;
  vFunding: TPair<string, TFundingState>;
  vSim: TSimOrder;
  vFill: TsgcTraderFill;
  i: Integer;
begin
  vFile := FSettings.StateFile;
  if vFile = '' then
  begin
    FDirtySince := 0;
    Exit;
  end;
  vRoot := TJSONObject.Create;
  try
    vRoot.AddPair('schema', TJSONNumber.Create(CS_SGCTRADER_PAPER_SCHEMA));
    vRoot.AddPair('nextOrderId', TJSONNumber.Create(FNextOrderId));
    vRoot.AddPair('nextTradeId', TJSONNumber.Create(FNextTradeId));
    vArray := TJSONArray.Create;
    vRoot.AddPair('balances', vArray);
    for vAsset in FWallet do
    begin
      vObj := TJSONObject.Create;
      vObj.AddPair('asset', vAsset.Key);
      vObj.AddPair('total', vAsset.Value.ToString);
      vArray.AddElement(vObj);
    end;
    vArray := TJSONArray.Create;
    vRoot.AddPair('positions', vArray);
    for vPosition in FSimPositions do
    begin
      vObj := TJSONObject.Create;
      vObj.AddPair('symbol', vPosition.Key);
      vObj.AddPair('asset', vPosition.Value.Asset);
      vObj.AddPair('qty', vPosition.Value.Qty.ToString);
      vObj.AddPair('entry', vPosition.Value.Entry.ToString);
      vObj.AddPair('margin', vPosition.Value.Margin.ToString);
      vArray.AddElement(vObj);
    end;
    vArray := TJSONArray.Create;
    vRoot.AddPair('leverage', vArray);
    for vLeverage in FLeverage do
    begin
      vObj := TJSONObject.Create;
      vObj.AddPair('symbol', vLeverage.Key);
      vObj.AddPair('leverage', TJSONNumber.Create(vLeverage.Value));
      vArray.AddElement(vObj);
    end;
    vArray := TJSONArray.Create;
    vRoot.AddPair('funding', vArray);
    for vFunding in FFunding do
    begin
      vObj := TJSONObject.Create;
      vObj.AddPair('symbol', vFunding.Key);
      vObj.AddPair('rate', vFunding.Value.Rate.ToString);
      vObj.AddPair('mark', vFunding.Value.Mark.ToString);
      vObj.AddPair('due', TJSONNumber.Create(vFunding.Value.Due));
      vObj.AddPair('paid', TJSONNumber.Create(vFunding.Value.Paid));
      vArray.AddElement(vObj);
    end;
    vArray := TJSONArray.Create;
    vRoot.AddPair('orders', vArray);
    for vId in FOpenIds do
      if FOpen.TryGetValue(vId, vSim) then
      begin
        vObj := DoOrderToJSON(vSim.order);
        vObj.AddPair('notional', vSim.notional.ToString);
        vObj.AddPair('triggered', TJSONBool.Create(vSim.triggered));
        vObj.AddPair('lockAsset', vSim.lockAsset);
        vObj.AddPair('lockUnit', vSim.lockUnit.ToString);
        vObj.AddPair('lock', vSim.lock.ToString);
        vArray.AddElement(vObj);
      end;
    vArray := TJSONArray.Create;
    vRoot.AddPair('history', vArray);
    for i := 0 to FFinal.Count - 1 do
      vArray.AddElement(DoOrderToJSON(FFinal[i]));
    vArray := TJSONArray.Create;
    vRoot.AddPair('fills', vArray);
    for vFill in FFills do
    begin
      vObj := TJSONObject.Create;
      vObj.AddPair('tradeId', vFill.TradeId);
      vObj.AddPair('exid', vFill.ExchangeOrderId);
      vObj.AddPair('cid', vFill.ClientOrderId);
      vObj.AddPair('symbol', vFill.Symbol);
      vObj.AddPair('side', sgcTraderEnumToStr(vFill.side));
      vObj.AddPair('price', vFill.Price.ToString);
      vObj.AddPair('qty', vFill.Qty.ToString);
      vObj.AddPair('fee', vFill.Fee.ToString);
      vObj.AddPair('feeAsset', vFill.FeeAsset);
      vObj.AddPair('maker', TJSONBool.Create(vFill.IsMaker));
      vObj.AddPair('time', TJSONNumber.Create(vFill.Time));
      vArray.AddElement(vObj);
    end;
    vText := vRoot.ToJSON;
  finally
    vRoot.Free;
  end;
  vDir := ExtractFileDir(vFile);
  if (vDir <> '') and not DirectoryExists(vDir) then
    ForceDirectories(vDir);
  vTmp := vFile + '.tmp';
  vBytes := TEncoding.UTF8.GetBytes(vText);
  vStream := TFileStream.Create(vTmp, fmCreate);
  try
    if Length(vBytes) > 0 then
      vStream.WriteBuffer(vBytes[0], Length(vBytes));
    FlushFileBuffers(vStream.Handle);
  finally
    vStream.Free;
  end;
  if not MoveFileEx(PChar(vTmp), PChar(vFile), MOVEFILE_REPLACE_EXISTING or
    MOVEFILE_WRITE_THROUGH) then
    RaiseLastOSError;
  FDirtySince := 0;
end;

procedure TsgcTraderBroker_Paper.DoTrySave;
begin
  try
    DoSave;
  except
    on E: Exception do
    begin
      FDirtySince := Max(Int64(1), DoNow);
      ReportMessage(bekError, '', 'Paper state not saved: ' + E.Message);
    end;
  end;
end;

procedure TsgcTraderBroker_Paper.DoLoad;
var
  vFile, vBad: string;
  vValue: TJSONValue;
begin
  DoResetState;
  FDirtySince := 0;
  vFile := FSettings.StateFile;
  if (vFile = '') or not FileExists(vFile) then
    Exit;
  try
    vValue := TJSONObject.ParseJSONValue(TFile.ReadAllText(vFile,
      TEncoding.UTF8));
    try
      if not(vValue is TJSONObject) then
        raise EsgcTraderBroker.Create('not a JSON object');
      DoReadState(TJSONObject(vValue));
    finally
      vValue.Free;
    end;
  except
    on E: Exception do
    begin
      DoResetState;
      vBad := vFile + '.bad';
      MoveFileEx(PChar(vFile), PChar(vBad), MOVEFILE_REPLACE_EXISTING);
      ReportMessage(bekError, '', 'Paper state ' + vFile + ' is corrupt (' +
        E.Message +
        '), starting with a clean account; the file was kept as ' + vBad);
      DoChanged;
    end;
  end;
end;

function TsgcTraderBroker_Paper.DoPublicKeepAliveMs: Int64;
begin
  // ... the market data of the source: the same silence counts
  if FSource <> nil then
    Result := FSource.PublicKeepAliveMs
  else
    Result := 0;
end;

end.
