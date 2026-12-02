{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Bybit_Parse;

{$I sgcVer.inc}
{ Bybit V5 parse layer: pure functions (no I/O, no broker state) that turn
  the V5 REST answers and the public and private WebSocket messages into the
  unified records of sgcTrader_Types. Categories spot and linear (USDT and
  USDC perpetuals); dated futures, inverse contracts and options are skipped
  and counted, never mapped.

  Venue reference: https://bybit-exchange.github.io/docs/v5/intro, pages
  market/instrument, market/kline, market/tickers, market/orderbook,
  market/recent-trade, account/fee-rate, order/create-order, error,
  websocket/public (orderbook, trade, kline, ticker) and
  websocket/private (order, execution, position, wallet).

  REST (cold path, System.JSON, raise EsgcTraderBybit on a retCode other
  than 0, a malformed body or a price or size off the instrument grid)
  - instruments-info: linear keeps contractType LinearPerpetual only. The
  tick and step texts are kept as sent ("0.10"): TsgcTraderDecimal is
  normalised, PriceDecimals and QtyDecimals hold the display precision.
  - kline and recent-trade answer newest first: both are returned oldest
  first.

  WebSocket
  - sgcTraderBybitRoute: event, snapshot flag, time, depth, interval and
  symbol from the topic ("orderbook.50.BTCUSDT", "kline.5.BTCUSDT",
  "publicTrade.BTCUSDT", "tickers.BTCUSDT", "order", "execution",
  "position", "wallet") or the op answers.
  - Public messages use sgcTrader_JSONScan and do not allocate (the level,
  trade and candle arrays grow only when a message has more items than
  their capacity); they return False on malformed or off grid input.
  - Book: u = 1 is a snapshot after a service restart (IsSnapshot True).
  Pass Slice(Bids, BidCount), Slice(Asks, AskCount) and SeqInfo to
  TsgcTraderOrderBook.ApplyDelta of a bspBybit book for both kinds.
  - Tickers: linear sends deltas; only the fields present and not blank are
  merged.
  - Private messages (order, execution, position, wallet) allocate, use
  System.JSON and never raise: False on malformed or off grid input. Items
  of another category, or orders and executions whose symbol is not in
  the registry, are skipped and counted. }

interface

uses
  System.SysUtils, System.Generics.Collections, System.JSON,
  // sgc
  sgcTrader_Decimal, sgcTrader_Types, sgcTrader_Instruments, sgcTrader_Candles,
  sgcTrader_OrderBook, sgcTrader_JSONScan;

const
  CS_SGCTRADER_BYBIT_SYMBOL_MAX = 32;
  CS_SGCTRADER_BYBIT_TRADE_ID_MAX = 48;
  { orderLinkId: up to 36 characters, letters, digits, "-" and "_" }
  CS_SGCTRADER_BYBIT_ORDERLINKID_MAX = 36;
  { the public default fees (non VIP), replaced by the account rates of
    /v5/account/fee-rate when the broker has keys }
  CS_SGCTRADER_BYBIT_SPOT_MAKER_FEE = '0.001';
  CS_SGCTRADER_BYBIT_SPOT_TAKER_FEE = '0.001';
  CS_SGCTRADER_BYBIT_LINEAR_MAKER_FEE = '0.0002';
  CS_SGCTRADER_BYBIT_LINEAR_TAKER_FEE = '0.00055';

type
  EsgcTraderBybit = class(Exception);

  TsgcTraderBybitCategory = (bycSpot, bycLinear);

  { the reasons the hub acts on, as for Binance }
  TsgcTraderBybitErrorReason = (byrOther, byrRateLimit, byrTimestamp,
    byrOrderRejected, byrUnknownOrder, byrFilterFailure);

  TsgcTraderBybitError = record
    Code: Integer;
    Msg: string;
    Reason: TsgcTraderBybitErrorReason;
  end;

  { the fields of a message whose venue value had no unified mapping }
  TsgcTraderBybitUnknown = (byuStatus, byuOrderType, byuTimeInForce);
  TsgcTraderBybitUnknownSet = set of TsgcTraderBybitUnknown;

  TsgcTraderBybitEvent = (byeUnknown, byeOrderBook, byePublicTrade, byeKline,
    byeTicker, byeOrder, byeExecution, byePosition, byeWallet,
    byeResponse, byePong);

  TsgcTraderBybitRoute = record
    event: TsgcTraderBybitEvent;
    { "type": "snapshot" }
    snapshot: Boolean;
    { "ts", or "creationTime" of the private topics }
    time: Int64;
    { orderbook.<depth>.<symbol> }
    depth: Integer;
    { kline.<interval>.<symbol>; IntervalKnown False for an unmapped one }
    interval: TsgcTraderInterval;
    IntervalKnown: Boolean;
    { "success" of an op answer }
    Success: Boolean;
    SymbolLen: Integer;
    SymbolChars: array [0 .. CS_SGCTRADER_BYBIT_SYMBOL_MAX - 1] of Char;
    function SymbolIs(const aNativeSymbol: string): Boolean;
    function symbol: string;
  end;

  TsgcTraderBybitSymbolInfo = record
    instrument: TsgcTraderInstrument;
    category: TsgcTraderBybitCategory;
    { the texts as sent ("0.10") and their decimals (2) }
    PriceTickText: string;
    LotStepText: string;
    PriceDecimals: Integer;
    QtyDecimals: Integer;
    { leverageFilter (linear); zero for spot. Instrument.MaxLeverage is the
      integer part of MaxLeverage }
    MinLeverage: TsgcTraderDecimal;
    MaxLeverage: TsgcTraderDecimal;
    LeverageStep: TsgcTraderDecimal;
    NativeStatus: string;
  end;

  TsgcTraderBybitInstruments = record
    Symbols: TArray<TsgcTraderBybitSymbolInfo>;
    { dated futures, inverse contracts and other non perpetual items }
    skipped: Integer;
    NextPageCursor: string;
  end;

  TsgcTraderBybitMarket = record
    category: TsgcTraderBybitCategory;
    NativeSymbol: string;
    symbol: string;
    PriceTick: TsgcTraderDecimal;
    LotStep: TsgcTraderDecimal;
    price: TsgcTraderJSONScanGrid;
    Qty: TsgcTraderJSONScanGrid;
    { False when the instrument has no native symbol or no valid grid }
    function Init(const aInstrument: TsgcTraderInstrument): Boolean;
  end;

  { Funding (linear only): rate, next time, mark and index price }
  TsgcTraderBybitTicker = record
    Ticker: TsgcTraderTicker;
    Funding: TsgcTraderFunding;
  end;

  { REST orderbook and WS orderbook.<depth>.<symbol> }
  TsgcTraderBybitBookUpdate = record
    { "ts" (WS) or result "ts" (REST) }
    EventTime: Int64;
    { "cts": the matching engine time }
    MatchTime: Int64;
    UpdateId: Int64;
    Seq: Int64;
    IsSnapshot: Boolean;
    Bids: TArray<TsgcTraderBookLevel>;
    Asks: TArray<TsgcTraderBookLevel>;
    BidCount: Integer;
    AskCount: Integer;
    procedure Init(aCapacity: Integer);
    function SeqInfo: TsgcTraderBookSeqInfo;
  end;

  TsgcTraderBybitTrade = record
    time: Int64;
    PriceTicks: Int64;
    QtyLots: Int64;
    { the taker side }
    Side: TsgcTraderSide;
    BlockTrade: Boolean;
    IdLen: Integer;
    IdChars: array [0 .. CS_SGCTRADER_BYBIT_TRADE_ID_MAX - 1] of Char;
    function Id: string;
  end;

  TsgcTraderBybitTrades = record
    EventTime: Int64;
    items: TArray<TsgcTraderBybitTrade>;
    Count: Integer;
    procedure Init(aCapacity: Integer);
  end;

  { Candles[i].Closed is the "confirm" flag }
  TsgcTraderBybitKlineUpdate = record
    EventTime: Int64;
    interval: TsgcTraderInterval;
    Candles: TArray<TsgcTraderCandle>;
    Count: Integer;
    procedure Init(aCapacity: Integer);
  end;

  { Order.Price is zero for market orders; the Qty of a market order is not
    checked against the lot grid (a spot market buy may be in quote units) }
  TsgcTraderBybitOrder = record
    category: TsgcTraderBybitCategory;
    NativeSymbol: string;
    order: TsgcTraderOrder;
    PositionIdx: Integer;
    CumExecFee: TsgcTraderDecimal;
    FeeCurrency: string;
  end;

  { HasFill is True for Trade, BustTrade, AdlTrade and BlockTrade with a
    quantity above zero: price and size are then on the grid. Funding and
    the other types carry the fee only. Fill.FeeAsset is feeCurrency, or
    the settle asset (linear), the base asset of a spot buy, the quote
    asset of a spot sell when feeCurrency is blank. }
  TsgcTraderBybitExecution = record
    category: TsgcTraderBybitCategory;
    NativeSymbol: string;
    ExecType: string;
    HasFill: Boolean;
    Fill: TsgcTraderFill;
    FeeRate: TsgcTraderDecimal;
    LeavesQty: TsgcTraderDecimal;
    Seq: Int64;
  end;

  { Position.Qty is signed (long positive) in base units; Position.Symbol is
    empty when NativeSymbol is not in the registry. Position.Leverage is the
    integer part of Leverage. Position.Margin is positionIM. }
  TsgcTraderBybitPosition = record
    NativeSymbol: string;
    PositionIdx: Integer;
    position: TsgcTraderPosition;
    Leverage: TsgcTraderDecimal;
    MaintMargin: Double;
    CumRealisedPnl: TsgcTraderDecimal;
    Seq: Int64;
  end;

  { Balance.Locked = locked (spot orders) + totalOrderIM (derivative
    orders) + totalPositionIM (position margin); Balance.Free =
    walletBalance - Locked - bonus, never below zero: the per coin
    formula of the wallet page (availableToWithdraw is deprecated for
    UNIFIED, availableToBorrow is always empty) }
  TsgcTraderBybitCoin = record
    AccountType: string;
    Balance: TsgcTraderBalance;
    WalletBalance: TsgcTraderDecimal;
    Equity: TsgcTraderDecimal;
    UnrealisedPnl: Double;
  end;

  { venue maps }
function sgcTraderBybitCategoryName(aCategory: TsgcTraderBybitCategory): string;
function sgcTraderBybitToCategory(const S: string;
  out aCategory: TsgcTraderBybitCategory): Boolean;
{ "1", "3", ..., "720", "D", "W", "M"; empty for ti1s (not offered) }
function sgcTraderBybitIntervalName(aInterval: TsgcTraderInterval): string;
function sgcTraderBybitToInterval(const S: string;
  out aInterval: TsgcTraderInterval): Boolean;
function sgcTraderBybitToSide(const S: string;
  out aSide: TsgcTraderSide): Boolean;
function sgcTraderBybitToTimeInForce(const S: string;
  out aTimeInForce: TsgcTraderTimeInForce): Boolean;
{ Created, Untriggered and Triggered are new; PartiallyFilledCanceled and
  Deactivated are canceled }
function sgcTraderBybitToOrderStatus(const S: string;
  out aStatus: TsgcTraderOrderStatus): Boolean;
{ orderType Market or Limit plus stopOrderType: blank or UNKNOWN is a plain
  order, TakeProfit and PartialTakeProfit take profit, the other stop kinds
  stop orders; False (with the stop fallback) for an unknown stop kind }
function sgcTraderBybitToOrderType(const aOrderType, aStopOrderType: string;
  out aType: TsgcTraderOrderType): Boolean;
{ 1 to 36 characters of A-Z, a-z, 0-9, "-" and "_" }
function sgcTraderBybitIsValidOrderLinkId(const aId: string): Boolean;
function sgcTraderBybitErrorReason(aCode: Integer): TsgcTraderBybitErrorReason;
{ True for a body with a retCode other than 0; never raises }
function sgcTraderBybitParseError(const aBody: string;
  out aError: TsgcTraderBybitError): Boolean;

{ REST }
function sgcTraderBybitParseInstruments(const aBody, aBrokerId: string)
  : TsgcTraderBybitInstruments;
{ False when the list has no item for aNativeSymbol }
function sgcTraderBybitParseFeeRate(const aBody, aNativeSymbol: string;
  out aMaker, aTaker: TsgcTraderDecimal): Boolean;
function sgcTraderBybitParseTickers(const aBody: string;
  const aMarket: TsgcTraderBybitMarket): TsgcTraderBybitTicker;
{ oldest first; a candle is closed when its open time plus the interval is
  not after aNowMs }
function sgcTraderBybitParseKlines(const aBody: string;
  aInterval: TsgcTraderInterval; aNowMs: Int64): TArray<TsgcTraderCandle>;
procedure sgcTraderBybitParseOrderBook(const aBody: string;
  const aMarket: TsgcTraderBybitMarket; var aBook: TsgcTraderBybitBookUpdate);
{ oldest first }
function sgcTraderBybitParseRecentTrades(const aBody: string;
  const aMarket: TsgcTraderBybitMarket): TArray<TsgcTraderTrade>;
{ create, amend and cancel answers: True with the ids for retCode 0; False
  with aError filled otherwise (code 0 when the body is not an envelope) }
function sgcTraderBybitParseOrderAck(const aBody: string;
  out aOrderId, aOrderLinkId: string; out aError: TsgcTraderBybitError)
  : Boolean;

{ WebSocket public }
{ False only for malformed JSON; an unknown topic gives byeUnknown }
function sgcTraderBybitRoute(const aText: string;
  out aRoute: TsgcTraderBybitRoute): Boolean;
function sgcTraderBybitWSParseOrderBook(const aText: string;
  const aMarket: TsgcTraderBybitMarket;
  var aUpdate: TsgcTraderBybitBookUpdate): Boolean;
function sgcTraderBybitWSParseTrades(const aText: string;
  const aMarket: TsgcTraderBybitMarket;
  var aTrades: TsgcTraderBybitTrades): Boolean;
function sgcTraderBybitToTrade(const aMarket: TsgcTraderBybitMarket;
  const aTrade: TsgcTraderBybitTrade): TsgcTraderTrade;
function sgcTraderBybitWSParseKline(const aText: string;
  var aUpdate: TsgcTraderBybitKlineUpdate): Boolean;
{ merges the fields present and not blank into aTicker; aTicker is left
  unchanged when the message is refused }
function sgcTraderBybitWSParseTicker(const aText: string;
  const aMarket: TsgcTraderBybitMarket;
  var aTicker: TsgcTraderBybitTicker): Boolean;

{ WebSocket private }
function sgcTraderBybitWSParseOrders(const aText, aBrokerId: string;
  aInstruments: TsgcTraderInstruments;
  out aOrders: TArray<TsgcTraderBybitOrder>; out aSkipped: Integer;
  var aUnknown: TsgcTraderBybitUnknownSet): Boolean;
function sgcTraderBybitWSParseExecutions(const aText, aBrokerId: string;
  aInstruments: TsgcTraderInstruments;
  out aExecutions: TArray<TsgcTraderBybitExecution>;
  out aSkipped: Integer): Boolean;
function sgcTraderBybitWSParsePositions(const aText, aBrokerId: string;
  aInstruments: TsgcTraderInstruments;
  out aPositions: TArray<TsgcTraderBybitPosition>;
  out aSkipped: Integer): Boolean;
function sgcTraderBybitWSParseWallet(const aText: string;
  out aCoins: TArray<TsgcTraderBybitCoin>): Boolean;

implementation

const
  CS_CATEGORY: array [TsgcTraderBybitCategory] of string = ('spot', 'linear');
  CS_INTERVAL: array [TsgcTraderInterval] of string = ('', '1', '3', '5', '15',
    '30', '60', '120', '240', '360', '720', 'D', 'W', 'M');
  CS_SIDE: array [TsgcTraderSide] of string = ('Buy', 'Sell');
  CS_TIF: array [TsgcTraderTimeInForce] of string = ('GTC', 'IOC', 'FOK',
    'PostOnly');
  CS_STATUS: array [0 .. 9] of string = ('Created', 'New', 'PartiallyFilled',
    'Filled', 'Cancelled', 'PartiallyFilledCanceled', 'Rejected', 'Untriggered',
    'Triggered', 'Deactivated');
  CS_STATUS_MAP: array [0 .. 9] of TsgcTraderOrderStatus = (tosNew, tosNew,
    tosPartiallyFilled, tosFilled, tosCanceled, tosCanceled, tosRejected,
    tosNew, tosNew, tosCanceled);
  CS_STOP_KINDS: array [0 .. 7] of string = ('Stop', 'StopLoss',
    'PartialStopLoss', 'tpslOrder', 'OcoOrder', 'BidirectionalTpslOrder',
    'TrailingStop', 'MmRateClose');
  CS_FILL_TYPES: array [0 .. 3] of string = ('Trade', 'BustTrade', 'AdlTrade',
    'BlockTrade');
  { the ticker fields read as Double, in DoTickerApply order }
  CS_TICKER: array [0 .. 12] of string = ('lastPrice', 'bid1Price', 'bid1Size',
    'ask1Price', 'ask1Size', 'highPrice24h', 'lowPrice24h', 'volume24h',
    'turnover24h', 'price24hPcnt', 'markPrice', 'indexPrice', 'fundingRate');
  CS_TICKER_NEXT_FUNDING = 'nextFundingTime';
  CS_NO_ERROR = 'EC_NoError';

  { ------------------------------------------------------------------------
    shared helpers
    ------------------------------------------------------------------------ }

function DoRange(const S: string): TsgcTraderJSONScanRange;
begin
  Result.Text := PChar(S);
  Result.Len := Length(S);
  Result.Escaped := False;
end;

function DoMark(var aSeen: Cardinal; aBit: Cardinal): Boolean; inline;
begin
  // ... a known member that appears twice makes the message ambiguous
  Result := (aSeen and aBit) = 0;
  aSeen := aSeen or aBit;
end;

function DoHas(aSeen, aMask: Cardinal): Boolean; inline;
begin
  Result := (aSeen and aMask) = aMask;
end;

function DoKeyIs(const aKey: TsgcTraderJSONScanRange; aChar: Char)
  : Boolean; inline;
begin
  Result := (aKey.Len = 1) and (aKey.Text[0] = aChar);
end;

function DoDecimals(const aText: string): Integer;
var
  vPos: Integer;
begin
  vPos := Pos('.', aText);
  if vPos = 0 then
    Result := 0
  else
    Result := Length(aText) - vPos;
end;

{ ------------------------------------------------------------------------
  venue maps
  ------------------------------------------------------------------------ }

function sgcTraderBybitCategoryName(aCategory: TsgcTraderBybitCategory): string;
begin
  Result := CS_CATEGORY[aCategory];
end;

function sgcTraderBybitToCategory(const S: string;
  out aCategory: TsgcTraderBybitCategory): Boolean;
var
  vCategory: TsgcTraderBybitCategory;
begin
  for vCategory := Low(TsgcTraderBybitCategory)
    to High(TsgcTraderBybitCategory) do
    if S = CS_CATEGORY[vCategory] then
    begin
      aCategory := vCategory;
      Exit(True);
    end;
  aCategory := bycSpot;
  Result := False;
end;

function sgcTraderBybitIntervalName(aInterval: TsgcTraderInterval): string;
begin
  Result := CS_INTERVAL[aInterval];
end;

function DoToInterval(const aText: TsgcTraderJSONScanRange;
  out aInterval: TsgcTraderInterval): Boolean;
var
  vInterval: TsgcTraderInterval;
begin
  for vInterval := Succ(Low(TsgcTraderInterval)) to High(TsgcTraderInterval) do
    if aText.Match(CS_INTERVAL[vInterval]) then
    begin
      aInterval := vInterval;
      Exit(True);
    end;
  aInterval := ti1m;
  Result := False;
end;

function sgcTraderBybitToInterval(const S: string;
  out aInterval: TsgcTraderInterval): Boolean;
begin
  Result := (S <> '') and DoToInterval(DoRange(S), aInterval);
end;

function sgcTraderBybitToSide(const S: string;
  out aSide: TsgcTraderSide): Boolean;
var
  vSide: TsgcTraderSide;
begin
  for vSide := Low(TsgcTraderSide) to High(TsgcTraderSide) do
    if S = CS_SIDE[vSide] then
    begin
      aSide := vSide;
      Exit(True);
    end;
  aSide := tsBuy;
  Result := False;
end;

function sgcTraderBybitToTimeInForce(const S: string;
  out aTimeInForce: TsgcTraderTimeInForce): Boolean;
var
  vTimeInForce: TsgcTraderTimeInForce;
begin
  for vTimeInForce := Low(TsgcTraderTimeInForce)
    to High(TsgcTraderTimeInForce) do
    if S = CS_TIF[vTimeInForce] then
    begin
      aTimeInForce := vTimeInForce;
      Exit(True);
    end;
  aTimeInForce := ttfGTC;
  Result := False;
end;

function sgcTraderBybitToOrderStatus(const S: string;
  out aStatus: TsgcTraderOrderStatus): Boolean;
var
  i: Integer;
begin
  for i := Low(CS_STATUS) to High(CS_STATUS) do
    if S = CS_STATUS[i] then
    begin
      aStatus := CS_STATUS_MAP[i];
      Exit(True);
    end;
  aStatus := tosUnknown;
  Result := False;
end;

function sgcTraderBybitToOrderType(const aOrderType, aStopOrderType: string;
  out aType: TsgcTraderOrderType): Boolean;
var
  vMarket: Boolean;
  i: Integer;
begin
  aType := totLimit;
  if aOrderType = 'Market' then
    vMarket := True
  else if aOrderType = 'Limit' then
    vMarket := False
  else
    Exit(False);
  Result := True;
  if (aStopOrderType = '') or (aStopOrderType = 'UNKNOWN') then
  begin
    if vMarket then
      aType := totMarket;
    Exit;
  end;
  if (aStopOrderType = 'TakeProfit') or (aStopOrderType = 'PartialTakeProfit')
  then
  begin
    if vMarket then
      aType := totTakeProfitMarket
    else
      aType := totTakeProfitLimit;
    Exit;
  end;
  if vMarket then
    aType := totStopMarket
  else
    aType := totStopLimit;
  Result := False;
  for i := Low(CS_STOP_KINDS) to High(CS_STOP_KINDS) do
    if aStopOrderType = CS_STOP_KINDS[i] then
      Exit(True);
end;

function sgcTraderBybitIsValidOrderLinkId(const aId: string): Boolean;
var
  vChar: Char;
begin
  Result := (aId <> '') and (Length(aId) <= CS_SGCTRADER_BYBIT_ORDERLINKID_MAX);
  if Result then
    for vChar in aId do
      if not CharInSet(vChar, ['0' .. '9', 'A' .. 'Z', 'a' .. 'z', '-', '_'])
      then
        Exit(False);
end;

function sgcTraderBybitErrorReason(aCode: Integer): TsgcTraderBybitErrorReason;
begin
  case aCode of
    10006, 10018, 170222:
      Result := byrRateLimit;
    10002:
      Result := byrTimestamp;
    110004, 110006, 110007, 110009, 110012, 110045, 170131:
      Result := byrOrderRejected;
    110001, 110008, 110010, 170142, 170213:
      Result := byrUnknownOrder;
    110003, 110017, 110094, 110120, 110121, 170132, 170133, 170134, 170136,
      170137, 170140, 170148, 170192, 170193, 170194, 170371, 170372:
      Result := byrFilterFailure;
  else
    Result := byrOther;
  end;
end;

{ ------------------------------------------------------------------------
  System.JSON helpers (REST and private messages)
  ------------------------------------------------------------------------ }

function DoParseRoot(const aBody, aWhat: string): TJSONValue;
begin
  Result := TJSONValue.ParseJSONValue(aBody, True);
  if Result = nil then
    raise EsgcTraderBybit.CreateFmt('%s: invalid JSON', [aWhat]);
end;

function DoObj(aValue: TJSONValue; const aWhat: string): TJSONObject;
begin
  if not(aValue is TJSONObject) then
    raise EsgcTraderBybit.CreateFmt('%s: object expected', [aWhat]);
  Result := TJSONObject(aValue);
end;

function DoArr(aValue: TJSONValue; const aWhat: string): TJSONArray;
begin
  if not(aValue is TJSONArray) then
    raise EsgcTraderBybit.CreateFmt('%s: array expected', [aWhat]);
  Result := TJSONArray(aValue);
end;

function DoStrOpt(aObject: TJSONObject; const aName, aDefault: string): string;
var
  vValue: TJSONValue;
begin
  vValue := aObject.GetValue(aName);
  if vValue is TJSONString then
    Result := TJSONString(vValue).Value
  else
    Result := aDefault;
end;

function DoStr(aObject: TJSONObject; const aName: string): string;
var
  vValue: TJSONValue;
begin
  vValue := aObject.GetValue(aName);
  if not(vValue is TJSONString) then
    raise EsgcTraderBybit.CreateFmt('"%s" missing', [aName]);
  Result := TJSONString(vValue).Value;
end;

{ a JSON number or a string of digits (Bybit sends times both ways) }
function DoHasInt(aObject: TJSONObject; const aName: string;
  out aValue: Int64): Boolean;
var
  vValue: TJSONValue;
  vText: string;
begin
  aValue := 0;
  vValue := aObject.GetValue(aName);
  if vValue is TJSONNumber then
    vText := TJSONNumber(vValue).ToString
  else if vValue is TJSONString then
    vText := TJSONString(vValue).Value
  else
    Exit(False);
  Result := sgcTraderJSONScanToInt64(PChar(vText), Length(vText), aValue);
end;

function DoInt(aObject: TJSONObject; const aName: string): Int64;
begin
  if not DoHasInt(aObject, aName, Result) then
    raise EsgcTraderBybit.CreateFmt('"%s" missing', [aName]);
end;

{ absent or blank gives 0 }
function DoIntOpt(aObject: TJSONObject; const aName: string): Int64;
var
  vValue: TJSONValue;
begin
  Result := 0;
  vValue := aObject.GetValue(aName);
  if (vValue = nil) or (vValue is TJSONNull) or
    ((vValue is TJSONString) and (TJSONString(vValue).Value = '')) then
    Exit;
  if not DoHasInt(aObject, aName, Result) then
    raise EsgcTraderBybit.CreateFmt('"%s": integer expected', [aName]);
end;

function DoBoolOpt(aObject: TJSONObject; const aName: string): Boolean;
var
  vValue: TJSONValue;
begin
  vValue := aObject.GetValue(aName);
  Result := (vValue is TJSONBool) and TJSONBool(vValue).AsBoolean;
end;

function DoTextDec(const aText, aName: string): TsgcTraderDecimal;
begin
  if not TsgcTraderDecimal.TryParse(aText, Result) then
    raise EsgcTraderBybit.CreateFmt('"%s": invalid decimal "%s"',
      [aName, aText]);
end;

{ absent or blank gives zero }
function DoDecOpt(aObject: TJSONObject; const aName: string): TsgcTraderDecimal;
var
  vText: string;
begin
  vText := DoStrOpt(aObject, aName, '');
  if vText = '' then
    Result := TsgcTraderDecimal.Zero
  else
    Result := DoTextDec(vText, aName);
end;

function DoDec(aObject: TJSONObject; const aName: string): TsgcTraderDecimal;
begin
  Result := DoTextDec(DoStr(aObject, aName), aName);
end;

{ an exact multiple of aStep, never rounded }
function DoOnGrid(const aValue, aStep: TsgcTraderDecimal; const aName: string)
  : TsgcTraderDecimal;
var
  vTicks: Int64;
begin
  if (aStep.Sign > 0) and not aValue.TryToTicks(aStep, vTicks) then
    raise EsgcTraderBybit.CreateFmt('"%s": %s is off the grid %s',
      [aName, aValue.ToString, aStep.ToString]);
  Result := aValue;
end;

function DoTextDouble(const aText, aName: string): Double;
begin
  if not sgcTraderJSONScanToDouble(PChar(aText), Length(aText), Result) then
    raise EsgcTraderBybit.CreateFmt('"%s": invalid number "%s"',
      [aName, aText]);
end;

{ absent or blank gives 0 }
function DoDoubleOpt(aObject: TJSONObject; const aName: string): Double;
var
  vText: string;
begin
  vText := DoStrOpt(aObject, aName, '');
  if vText = '' then
    Result := 0
  else
    Result := DoTextDouble(vText, aName);
end;

function DoTicks(const aText: string; const aGrid: TsgcTraderJSONScanGrid;
  const aName: string): Int64;
begin
  if not sgcTraderJSONScanToTicks(PChar(aText), Length(aText), aGrid, Result)
  then
    raise EsgcTraderBybit.CreateFmt('"%s": %s is off the grid', [aName, aText]);
end;

function DoSide(aObject: TJSONObject): TsgcTraderSide;
begin
  if not sgcTraderBybitToSide(DoStr(aObject, 'side'), Result) then
    raise EsgcTraderBybit.Create('"side": Buy or Sell expected');
end;

{ the "result" object of a REST answer; raises on a retCode other than 0 }
function DoResult(aRoot: TJSONValue; const aWhat: string): TJSONObject;
var
  vObject: TJSONObject;
  vCode: Int64;
begin
  vObject := DoObj(aRoot, aWhat);
  if not DoHasInt(vObject, 'retCode', vCode) then
    raise EsgcTraderBybit.CreateFmt('%s: retCode missing', [aWhat]);
  if vCode <> 0 then
    raise EsgcTraderBybit.CreateFmt('%s: retCode %d: %s',
      [aWhat, vCode, DoStrOpt(vObject, 'retMsg', '')]);
  Result := DoObj(vObject.GetValue('result'), aWhat + ' result');
end;

function DoKindOf(aCategory: TsgcTraderBybitCategory): TsgcTraderMarketKind;
begin
  if aCategory = bycSpot then
    Result := tmkSpot
  else
    Result := tmkLinearPerp;
end;

{ TsgcTraderBybitRoute }

function TsgcTraderBybitRoute.SymbolIs(const aNativeSymbol: string): Boolean;
begin
  Result := (SymbolLen = Length(aNativeSymbol)) and
    ((SymbolLen = 0) or CompareMem(@SymbolChars[0], Pointer(aNativeSymbol),
    SymbolLen * SizeOf(Char)));
end;

function TsgcTraderBybitRoute.symbol: string;
begin
  SetString(Result, PChar(@SymbolChars[0]), SymbolLen);
end;

{ TsgcTraderBybitMarket }

function TsgcTraderBybitMarket.Init(const aInstrument
  : TsgcTraderInstrument): Boolean;
begin
  if aInstrument.Kind = tmkSpot then
    category := bycSpot
  else
    category := bycLinear;
  NativeSymbol := aInstrument.NativeSymbol;
  symbol := aInstrument.symbol.ToString;
  PriceTick := aInstrument.PriceTick;
  LotStep := aInstrument.LotStep;
  Result := (NativeSymbol <> '') and (PriceTick.Sign > 0) and (LotStep.Sign > 0)
    and price.Init(PriceTick) and Qty.Init(LotStep);
end;

{ TsgcTraderBybitBookUpdate }

procedure TsgcTraderBybitBookUpdate.Init(aCapacity: Integer);
begin
  SetLength(Bids, aCapacity);
  SetLength(Asks, aCapacity);
  EventTime := 0;
  MatchTime := 0;
  UpdateId := 0;
  Seq := 0;
  IsSnapshot := False;
  BidCount := 0;
  AskCount := 0;
end;

function TsgcTraderBybitBookUpdate.SeqInfo: TsgcTraderBookSeqInfo;
begin
  Result := Default (TsgcTraderBookSeqInfo);
  Result.LastId := UpdateId;
  Result.Seq := Seq;
  Result.IsSnapshot := IsSnapshot;
  Result.EventTime := EventTime;
end;

{ TsgcTraderBybitTrade }

function TsgcTraderBybitTrade.Id: string;
begin
  SetString(Result, PChar(@IdChars[0]), IdLen);
end;

{ TsgcTraderBybitTrades }

procedure TsgcTraderBybitTrades.Init(aCapacity: Integer);
begin
  SetLength(items, aCapacity);
  EventTime := 0;
  Count := 0;
end;

{ TsgcTraderBybitKlineUpdate }

procedure TsgcTraderBybitKlineUpdate.Init(aCapacity: Integer);
begin
  SetLength(Candles, aCapacity);
  EventTime := 0;
  interval := ti1m;
  Count := 0;
end;

{ ------------------------------------------------------------------------
  errors and acks
  ------------------------------------------------------------------------ }

function sgcTraderBybitParseError(const aBody: string;
  out aError: TsgcTraderBybitError): Boolean;
var
  vRoot: TJSONValue;
  vCode: Int64;
begin
  aError := Default (TsgcTraderBybitError);
  Result := False;
  vRoot := TJSONValue.ParseJSONValue(aBody, True);
  if vRoot = nil then
    Exit;
  try
    if (vRoot is TJSONObject) and DoHasInt(TJSONObject(vRoot), 'retCode', vCode)
      and (vCode <> 0) and (vCode >= Low(Integer)) and (vCode <= High(Integer))
    then
    begin
      aError.Code := Integer(vCode);
      aError.Msg := DoStrOpt(TJSONObject(vRoot), 'retMsg', '');
      aError.Reason := sgcTraderBybitErrorReason(aError.Code);
      Result := True;
    end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderBybitParseOrderAck(const aBody: string;
  out aOrderId, aOrderLinkId: string; out aError: TsgcTraderBybitError)
  : Boolean;
var
  vRoot, vResult: TJSONValue;
  vCode: Int64;
begin
  aOrderId := '';
  aOrderLinkId := '';
  Result := False;
  if sgcTraderBybitParseError(aBody, aError) then
    Exit;
  vRoot := TJSONValue.ParseJSONValue(aBody, True);
  if vRoot = nil then
    Exit;
  try
    if not((vRoot is TJSONObject) and DoHasInt(TJSONObject(vRoot), 'retCode',
      vCode)) then
      Exit;
    vResult := TJSONObject(vRoot).GetValue('result');
    if vResult is TJSONObject then
    begin
      aOrderId := DoStrOpt(TJSONObject(vResult), 'orderId', '');
      aOrderLinkId := DoStrOpt(TJSONObject(vResult), 'orderLinkId', '');
    end;
    Result := aOrderId <> '';
  finally
    vRoot.Free;
  end;
end;

{ ------------------------------------------------------------------------
  REST
  ------------------------------------------------------------------------ }

{ False: skipped (not a perpetual of the category) }
function DoSymbolInfo(aItem: TJSONObject; aCategory: TsgcTraderBybitCategory;
  const aBrokerId: string; out aInfo: TsgcTraderBybitSymbolInfo): Boolean;
var
  vPrice, vLot: TJSONObject;
  vLeverage: TJSONValue;
  vValid: Boolean;
begin
  Result := False;
  aInfo := Default (TsgcTraderBybitSymbolInfo);
  if (aCategory = bycLinear) and
    (DoStrOpt(aItem, 'contractType', '') <> 'LinearPerpetual') then
    Exit;
  aInfo.category := aCategory;
  aInfo.NativeStatus := DoStr(aItem, 'status');
  aInfo.instrument.BrokerId := aBrokerId;
  aInfo.instrument.NativeSymbol := DoStr(aItem, 'symbol');
  aInfo.instrument.Kind := DoKindOf(aCategory);
  aInfo.instrument.symbol.Kind := aInfo.instrument.Kind;
  aInfo.instrument.symbol.Base := DoStr(aItem, 'baseCoin');
  aInfo.instrument.symbol.Quote := DoStr(aItem, 'quoteCoin');
  if aCategory = bycLinear then
  begin
    // ... a linear perpetual settles in its quote coin (USDT or USDC)
    aInfo.instrument.symbol.Settle := DoStr(aItem, 'settleCoin');
    if aInfo.instrument.symbol.Settle <> aInfo.instrument.symbol.Quote then
      Exit;
  end;
  vPrice := DoObj(aItem.GetValue('priceFilter'), 'priceFilter');
  vLot := DoObj(aItem.GetValue('lotSizeFilter'), 'lotSizeFilter');
  aInfo.PriceTickText := DoStr(vPrice, 'tickSize');
  if aCategory = bycSpot then
    aInfo.LotStepText := DoStr(vLot, 'basePrecision')
  else
    aInfo.LotStepText := DoStr(vLot, 'qtyStep');
  aInfo.PriceDecimals := DoDecimals(aInfo.PriceTickText);
  aInfo.QtyDecimals := DoDecimals(aInfo.LotStepText);
  aInfo.instrument.PriceTick := DoTextDec(aInfo.PriceTickText, 'tickSize');
  aInfo.instrument.LotStep := DoTextDec(aInfo.LotStepText, 'qtyStep');
  aInfo.instrument.MinQty := DoDecOpt(vLot, 'minOrderQty');
  aInfo.instrument.MaxQty := DoDecOpt(vLot, 'maxOrderQty');
  aInfo.instrument.ContractSize := TsgcTraderDecimal.Create(1);
  if aCategory = bycSpot then
  begin
    aInfo.instrument.MinNotional := DoDecOpt(vLot, 'minOrderAmt');
    sgcTraderSetFees(aInfo.instrument,
      TsgcTraderDecimal.Parse(CS_SGCTRADER_BYBIT_SPOT_MAKER_FEE),
      TsgcTraderDecimal.Parse(CS_SGCTRADER_BYBIT_SPOT_TAKER_FEE), True);
  end
  else
  begin
    aInfo.instrument.MinNotional := DoDecOpt(vLot, 'minNotionalValue');
    vLeverage := aItem.GetValue('leverageFilter');
    if vLeverage is TJSONObject then
    begin
      aInfo.MinLeverage := DoDecOpt(TJSONObject(vLeverage), 'minLeverage');
      aInfo.MaxLeverage := DoDecOpt(TJSONObject(vLeverage), 'maxLeverage');
      aInfo.LeverageStep := DoDecOpt(TJSONObject(vLeverage), 'leverageStep');
      aInfo.instrument.MaxLeverage := Trunc(aInfo.MaxLeverage.ToDouble);
    end;
    sgcTraderSetFees(aInfo.instrument,
      TsgcTraderDecimal.Parse(CS_SGCTRADER_BYBIT_LINEAR_MAKER_FEE),
      TsgcTraderDecimal.Parse(CS_SGCTRADER_BYBIT_LINEAR_TAKER_FEE), True);
  end;
  vValid := (aInfo.instrument.PriceTick.Sign > 0) and
    (aInfo.instrument.LotStep.Sign > 0);
  if (aInfo.NativeStatus = 'Trading') and vValid then
    aInfo.instrument.Status := tisTrading
  else if aInfo.NativeStatus = 'Closed' then
    aInfo.instrument.Status := tisDelisted
  else
    aInfo.instrument.Status := tisHalted;
  Result := True;
end;

function sgcTraderBybitParseInstruments(const aBody, aBrokerId: string)
  : TsgcTraderBybitInstruments;
const
  CS_WHAT = 'instruments-info';
var
  vRoot: TJSONValue;
  vResult: TJSONObject;
  vList: TJSONArray;
  vCategory: TsgcTraderBybitCategory;
  i, vCount: Integer;
begin
  Result := Default (TsgcTraderBybitInstruments);
  vRoot := DoParseRoot(aBody, CS_WHAT);
  try
    vResult := DoResult(vRoot, CS_WHAT);
    if not sgcTraderBybitToCategory(DoStr(vResult, 'category'), vCategory) then
      raise EsgcTraderBybit.CreateFmt('%s: category spot or linear expected',
        [CS_WHAT]);
    vList := DoArr(vResult.GetValue('list'), CS_WHAT + ' list');
    SetLength(Result.Symbols, vList.Count);
    vCount := 0;
    for i := 0 to vList.Count - 1 do
      if DoSymbolInfo(DoObj(vList.items[i], CS_WHAT + ' item'), vCategory,
        aBrokerId, Result.Symbols[vCount]) then
        Inc(vCount)
      else
        Inc(Result.skipped);
    SetLength(Result.Symbols, vCount);
    Result.NextPageCursor := DoStrOpt(vResult, 'nextPageCursor', '');
  finally
    vRoot.Free;
  end;
end;

function sgcTraderBybitParseFeeRate(const aBody, aNativeSymbol: string;
  out aMaker, aTaker: TsgcTraderDecimal): Boolean;
const
  CS_WHAT = 'fee-rate';
var
  vRoot: TJSONValue;
  vList: TJSONArray;
  vItem: TJSONObject;
  i: Integer;
begin
  Result := False;
  aMaker := TsgcTraderDecimal.Zero;
  aTaker := TsgcTraderDecimal.Zero;
  vRoot := DoParseRoot(aBody, CS_WHAT);
  try
    vList := DoArr(DoResult(vRoot, CS_WHAT).GetValue('list'),
      CS_WHAT + ' list');
    for i := 0 to vList.Count - 1 do
    begin
      vItem := DoObj(vList.items[i], CS_WHAT + ' item');
      if DoStrOpt(vItem, 'symbol', '') = aNativeSymbol then
      begin
        aMaker := DoDec(vItem, 'makerFeeRate');
        aTaker := DoDec(vItem, 'takerFeeRate');
        Exit(True);
      end;
    end;
  finally
    vRoot.Free;
  end;
end;

function DoTickerField(const aKey: TsgcTraderJSONScanRange): Integer;
var
  i: Integer;
begin
  for i := Low(CS_TICKER) to High(CS_TICKER) do
    if aKey.Match(CS_TICKER[i]) then
      Exit(i);
  if aKey.Match(CS_TICKER_NEXT_FUNDING) then
    Result := High(CS_TICKER) + 1
  else
    Result := -1;
end;

{ a blank value never overwrites; False for a value that is not a number }
function DoTickerApply(aField: Integer; const aValue: TsgcTraderJSONScanRange;
  var aTicker: TsgcTraderBybitTicker): Boolean;
var
  vDouble: Double;
  vInt: Int64;
begin
  Result := True;
  if aValue.Len = 0 then
    Exit;
  if aField > High(CS_TICKER) then
  begin
    Result := aValue.TryToInt64(vInt);
    if Result then
      aTicker.Funding.NextTime := vInt;
    Exit;
  end;
  Result := aValue.TryToDouble(vDouble);
  if not Result then
    Exit;
  case aField of
    0:
      aTicker.Ticker.Last := vDouble;
    1:
      aTicker.Ticker.Bid := vDouble;
    2:
      aTicker.Ticker.BidQty := vDouble;
    3:
      aTicker.Ticker.Ask := vDouble;
    4:
      aTicker.Ticker.AskQty := vDouble;
    5:
      aTicker.Ticker.High24h := vDouble;
    6:
      aTicker.Ticker.Low24h := vDouble;
    7:
      aTicker.Ticker.Volume24h := vDouble;
    8:
      aTicker.Ticker.QuoteVolume24h := vDouble;
    9:
      // ... price24hPcnt is a fraction
      aTicker.Ticker.Change24hPct := vDouble * 100;
    10:
      aTicker.Funding.MarkPrice := vDouble;
    11:
      aTicker.Funding.IndexPrice := vDouble;
    12:
      aTicker.Funding.Rate := vDouble;
  end;
end;

function sgcTraderBybitParseTickers(const aBody: string;
  const aMarket: TsgcTraderBybitMarket): TsgcTraderBybitTicker;
const
  CS_WHAT = 'tickers';
var
  vRoot, vValue: TJSONValue;
  vList: TJSONArray;
  vItem: TJSONObject;
  i, vField: Integer;
  vText: string;
  vFound: Boolean;
begin
  Result := Default (TsgcTraderBybitTicker);
  vFound := False;
  vRoot := DoParseRoot(aBody, CS_WHAT);
  try
    vList := DoArr(DoResult(vRoot, CS_WHAT).GetValue('list'),
      CS_WHAT + ' list');
    for i := 0 to vList.Count - 1 do
    begin
      vItem := DoObj(vList.items[i], CS_WHAT + ' item');
      if DoStrOpt(vItem, 'symbol', '') <> aMarket.NativeSymbol then
        Continue;
      for vField := 0 to High(CS_TICKER) + 1 do
      begin
        if vField > High(CS_TICKER) then
          vValue := vItem.GetValue(CS_TICKER_NEXT_FUNDING)
        else
          vValue := vItem.GetValue(CS_TICKER[vField]);
        if not(vValue is TJSONString) then
          Continue;
        vText := TJSONString(vValue).Value;
        if not DoTickerApply(vField, DoRange(vText), Result) then
          raise EsgcTraderBybit.CreateFmt('%s: invalid number "%s"',
            [CS_WHAT, vText]);
      end;
      vFound := True;
      Break;
    end;
    if not vFound then
      raise EsgcTraderBybit.CreateFmt('%s: no item for %s',
        [CS_WHAT, aMarket.NativeSymbol]);
    DoHasInt(DoObj(vRoot, CS_WHAT), 'time', Result.Ticker.time);
  finally
    vRoot.Free;
  end;
  Result.Ticker.symbol := aMarket.symbol;
  Result.Funding.symbol := aMarket.symbol;
end;

function DoCell(aRow: TJSONArray; aIndex: Integer): string;
begin
  if not(aRow.items[aIndex] is TJSONString) then
    raise EsgcTraderBybit.Create('kline: string expected');
  Result := TJSONString(aRow.items[aIndex]).Value;
end;

function sgcTraderBybitParseKlines(const aBody: string;
  aInterval: TsgcTraderInterval; aNowMs: Int64): TArray<TsgcTraderCandle>;
const
  CS_WHAT = 'kline';
var
  vRoot: TJSONValue;
  vList, vRow: TJSONArray;
  i, vCount: Integer;
  vIntervalMs: Int64;
  vCandle: TsgcTraderCandle;
  vText: string;
begin
  vIntervalMs := sgcTraderIntervalMs(aInterval);
  vRoot := DoParseRoot(aBody, CS_WHAT);
  try
    vList := DoArr(DoResult(vRoot, CS_WHAT).GetValue('list'),
      CS_WHAT + ' list');
    vCount := vList.Count;
    SetLength(Result, vCount);
    for i := 0 to vCount - 1 do
    begin
      vRow := DoArr(vList.items[i], CS_WHAT + ' row');
      if vRow.Count < 6 then
        raise EsgcTraderBybit.Create('kline: short row');
      vText := DoCell(vRow, 0);
      if not sgcTraderJSONScanToInt64(PChar(vText), Length(vText),
        vCandle.OpenTime) then
        raise EsgcTraderBybit.Create('kline: time expected');
      vCandle.Open := DoTextDouble(DoCell(vRow, 1), 'open');
      vCandle.High := DoTextDouble(DoCell(vRow, 2), 'high');
      vCandle.Low := DoTextDouble(DoCell(vRow, 3), 'low');
      vCandle.Close := DoTextDouble(DoCell(vRow, 4), 'close');
      vCandle.Volume := DoTextDouble(DoCell(vRow, 5), 'volume');
      vCandle.Closed := vCandle.OpenTime + vIntervalMs <= aNowMs;
      // ... newest first: row i goes to vCount - 1 - i
      Result[vCount - 1 - i] := vCandle;
    end;
    for i := 1 to vCount - 1 do
      if Result[i].OpenTime <= Result[i - 1].OpenTime then
        raise EsgcTraderBybit.Create('kline: rows out of order');
  finally
    vRoot.Free;
  end;
end;

procedure DoRestLevels(aValue: TJSONValue; const aMarket: TsgcTraderBybitMarket;
  var aLevels: TArray<TsgcTraderBookLevel>; out aCount: Integer);
var
  vList, vRow: TJSONArray;
  i: Integer;
begin
  vList := DoArr(aValue, 'orderbook side');
  aCount := vList.Count;
  if Length(aLevels) < aCount then
    SetLength(aLevels, aCount);
  for i := 0 to aCount - 1 do
  begin
    vRow := DoArr(vList.items[i], 'orderbook level');
    if (vRow.Count < 2) or not(vRow.items[0] is TJSONString) or
      not(vRow.items[1] is TJSONString) then
      raise EsgcTraderBybit.Create('orderbook: [price, size] expected');
    aLevels[i].PriceTicks := DoTicks(TJSONString(vRow.items[0]).Value,
      aMarket.price, 'price');
    aLevels[i].QtyLots := DoTicks(TJSONString(vRow.items[1]).Value,
      aMarket.Qty, 'size');
  end;
end;

procedure sgcTraderBybitParseOrderBook(const aBody: string;
  const aMarket: TsgcTraderBybitMarket; var aBook: TsgcTraderBybitBookUpdate);
const
  CS_WHAT = 'orderbook';
var
  vRoot: TJSONValue;
  vResult: TJSONObject;
begin
  aBook.BidCount := 0;
  aBook.AskCount := 0;
  vRoot := DoParseRoot(aBody, CS_WHAT);
  try
    vResult := DoResult(vRoot, CS_WHAT);
    if DoStr(vResult, 's') <> aMarket.NativeSymbol then
      raise EsgcTraderBybit.CreateFmt('%s: %s expected',
        [CS_WHAT, aMarket.NativeSymbol]);
    DoRestLevels(vResult.GetValue('b'), aMarket, aBook.Bids, aBook.BidCount);
    DoRestLevels(vResult.GetValue('a'), aMarket, aBook.Asks, aBook.AskCount);
    aBook.UpdateId := DoInt(vResult, 'u');
    aBook.Seq := DoIntOpt(vResult, 'seq');
    aBook.EventTime := DoIntOpt(vResult, 'ts');
    aBook.MatchTime := DoIntOpt(vResult, 'cts');
    aBook.IsSnapshot := True;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderBybitParseRecentTrades(const aBody: string;
  const aMarket: TsgcTraderBybitMarket): TArray<TsgcTraderTrade>;
const
  CS_WHAT = 'recent-trade';
var
  vRoot: TJSONValue;
  vList: TJSONArray;
  vItem: TJSONObject;
  vTrade: TsgcTraderTrade;
  i, vCount: Integer;
begin
  vRoot := DoParseRoot(aBody, CS_WHAT);
  try
    vList := DoArr(DoResult(vRoot, CS_WHAT).GetValue('list'),
      CS_WHAT + ' list');
    vCount := vList.Count;
    SetLength(Result, vCount);
    for i := 0 to vCount - 1 do
    begin
      vItem := DoObj(vList.items[i], CS_WHAT + ' item');
      if DoStr(vItem, 'symbol') <> aMarket.NativeSymbol then
        raise EsgcTraderBybit.CreateFmt('%s: %s expected',
          [CS_WHAT, aMarket.NativeSymbol]);
      vTrade.symbol := aMarket.symbol;
      vTrade.TradeId := DoStr(vItem, 'execId');
      vTrade.price := DoOnGrid(DoDec(vItem, 'price'),
        aMarket.PriceTick, 'price');
      vTrade.Qty := DoOnGrid(DoDec(vItem, 'size'), aMarket.LotStep, 'size');
      vTrade.Side := DoSide(vItem);
      vTrade.time := DoInt(vItem, 'time');
      // ... newest first: item i goes to vCount - 1 - i
      Result[vCount - 1 - i] := vTrade;
    end;
  finally
    vRoot.Free;
  end;
end;

{ ------------------------------------------------------------------------
  WebSocket public (sgcTrader_JSONScan)
  ------------------------------------------------------------------------ }

{ part aIndex of a dotted topic ("orderbook.50.BTCUSDT") }
function DoTopicPart(const aTopic: TsgcTraderJSONScanRange; aIndex: Integer;
  out aPart: TsgcTraderJSONScanRange): Boolean;
var
  i, vStart, vPart: Integer;
begin
  Result := False;
  aPart.Text := aTopic.Text;
  aPart.Len := 0;
  aPart.Escaped := False;
  if aTopic.Escaped then
    Exit;
  vStart := 0;
  vPart := 0;
  for i := 0 to aTopic.Len do
    if (i = aTopic.Len) or (aTopic.Text[i] = '.') then
    begin
      if vPart = aIndex then
      begin
        aPart.Text := aTopic.Text + vStart;
        aPart.Len := i - vStart;
        Exit(aPart.Len > 0);
      end;
      Inc(vPart);
      vStart := i + 1;
    end;
end;

function DoRouteSymbol(const aTopic: TsgcTraderJSONScanRange; aIndex: Integer;
  var aRoute: TsgcTraderBybitRoute): Boolean;
var
  vPart: TsgcTraderJSONScanRange;
begin
  Result := DoTopicPart(aTopic, aIndex, vPart) and
    (vPart.Len <= CS_SGCTRADER_BYBIT_SYMBOL_MAX);
  if Result then
  begin
    Move(vPart.Text^, aRoute.SymbolChars[0], vPart.Len * SizeOf(Char));
    aRoute.SymbolLen := vPart.Len;
  end;
end;

procedure DoRouteTopic(const aTopic: TsgcTraderJSONScanRange;
  var aRoute: TsgcTraderBybitRoute);
var
  vHead, vMid: TsgcTraderJSONScanRange;
  vDepth: Int64;
  vHasMid: Boolean;
begin
  if not DoTopicPart(aTopic, 0, vHead) then
    Exit;
  vHasMid := DoTopicPart(aTopic, 1, vMid);
  if vHead.Match('orderbook') then
  begin
    if vHasMid and vMid.TryToInt64(vDepth) and (vDepth > 0) and
      (vDepth <= MaxInt) and DoRouteSymbol(aTopic, 2, aRoute) then
    begin
      aRoute.event := byeOrderBook;
      aRoute.depth := Integer(vDepth);
    end;
  end
  else if vHead.Match('kline') then
  begin
    if vHasMid and DoRouteSymbol(aTopic, 2, aRoute) then
    begin
      aRoute.event := byeKline;
      aRoute.IntervalKnown := DoToInterval(vMid, aRoute.interval);
    end;
  end
  else if vHead.Match('publicTrade') then
  begin
    if DoRouteSymbol(aTopic, 1, aRoute) then
      aRoute.event := byePublicTrade;
  end
  else if vHead.Match('tickers') then
  begin
    if DoRouteSymbol(aTopic, 1, aRoute) then
      aRoute.event := byeTicker;
  end
  else if vHead.Match('order') then
    aRoute.event := byeOrder
  else if vHead.Match('execution') then
  begin
    // ... execution.fast carries no fee: not routed as an execution
    if not(vHasMid and vMid.Match('fast')) then
      aRoute.event := byeExecution;
  end
  else if vHead.Match('position') then
    aRoute.event := byePosition
  else if vHead.Match('wallet') then
    aRoute.event := byeWallet;
end;

function sgcTraderBybitRoute(const aText: string;
  out aRoute: TsgcTraderBybitRoute): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey, vValue, vTopic, vOp: TsgcTraderJSONScanRange;
  vFirst, vOK, vHasTopic, vHasOp: Boolean;
begin
  Result := False;
  aRoute.event := byeUnknown;
  aRoute.snapshot := False;
  aRoute.time := 0;
  aRoute.depth := 0;
  aRoute.interval := ti1m;
  aRoute.IntervalKnown := False;
  aRoute.Success := False;
  aRoute.SymbolLen := 0;
  vHasTopic := False;
  vHasOp := False;
  vScan.Init(aText);
  if not vScan.BeginObject then
    Exit;
  vFirst := True;
  repeat
    case vScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Match('topic') then
    begin
      vOK := vScan.ReadString(vTopic);
      vHasTopic := vOK;
    end
    else if vKey.Match('type') then
    begin
      vOK := vScan.ReadString(vValue);
      aRoute.snapshot := vOK and vValue.Match('snapshot');
    end
    else if vKey.Match('ts') or vKey.Match('creationTime') then
      vOK := vScan.ReadInt64(aRoute.time)
    else if vKey.Match('op') then
    begin
      vOK := vScan.ReadString(vOp);
      vHasOp := vOK;
    end
    else if vKey.Match('success') then
      vOK := vScan.ReadBoolean(aRoute.Success)
    else
      vOK := vScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  if not vScan.Finish then
    Exit;
  if vHasTopic then
    DoRouteTopic(vTopic, aRoute)
  else if vHasOp then
  begin
    if vOp.Match('ping') or vOp.Match('pong') then
      aRoute.event := byePong
    else
      aRoute.event := byeResponse;
  end;
  Result := True;
end;

function DoReadLevels(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderBybitMarket;
  var aLevels: TArray<TsgcTraderBookLevel>; out aCount: Integer): Boolean;
var
  vFirst, vField: Boolean;
  vText: TsgcTraderJSONScanRange;
begin
  Result := False;
  aCount := 0;
  if not aScan.BeginArray then
    Exit;
  vFirst := True;
  repeat
    case aScan.NextElement(vFirst) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if aCount > High(aLevels) then
      SetLength(aLevels, Length(aLevels) * 2 + 16);
    if not aScan.BeginArray then
      Exit;
    vField := True;
    if (aScan.NextElement(vField) <> jssItem) or not aScan.ReadText(vText) or
      not vText.TryToTicks(aMarket.price, aLevels[aCount].PriceTicks) then
      Exit;
    if (aScan.NextElement(vField) <> jssItem) or not aScan.ReadText(vText) or
      not vText.TryToTicks(aMarket.Qty, aLevels[aCount].QtyLots) then
      Exit;
    if aScan.NextElement(vField) <> jssEnd then
      Exit;
    Inc(aCount);
  until False;
  Result := True;
end;

function DoReadBookData(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderBybitMarket;
  var aUpdate: TsgcTraderBybitBookUpdate): Boolean;
const
  CS_S = 1;
  CS_U = 2;
  CS_B = 4;
  CS_A = 8;
  CS_SEQ = 16;
var
  vKey, vValue: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
  vSeen: Cardinal;
begin
  Result := False;
  vSeen := 0;
  if not aScan.BeginObject then
    Exit;
  vFirst := True;
  repeat
    case aScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if DoKeyIs(vKey, 's') then
      vOK := DoMark(vSeen, CS_S) and aScan.ReadString(vValue) and
        vValue.Match(aMarket.NativeSymbol)
    else if DoKeyIs(vKey, 'b') then
      vOK := DoMark(vSeen, CS_B) and DoReadLevels(aScan, aMarket, aUpdate.Bids,
        aUpdate.BidCount)
    else if DoKeyIs(vKey, 'a') then
      vOK := DoMark(vSeen, CS_A) and DoReadLevels(aScan, aMarket, aUpdate.Asks,
        aUpdate.AskCount)
    else if DoKeyIs(vKey, 'u') then
      vOK := DoMark(vSeen, CS_U) and aScan.ReadInt64(aUpdate.UpdateId)
    else if vKey.Match('seq') then
      vOK := DoMark(vSeen, CS_SEQ) and aScan.ReadInt64(aUpdate.Seq)
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := DoHas(vSeen, CS_S or CS_U);
end;

function sgcTraderBybitWSParseOrderBook(const aText: string;
  const aMarket: TsgcTraderBybitMarket;
  var aUpdate: TsgcTraderBybitBookUpdate): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey, vValue: TsgcTraderJSONScanRange;
  vFirst, vOK, vData, vSnapshot: Boolean;
begin
  Result := False;
  aUpdate.EventTime := 0;
  aUpdate.MatchTime := 0;
  aUpdate.UpdateId := 0;
  aUpdate.Seq := 0;
  aUpdate.IsSnapshot := False;
  aUpdate.BidCount := 0;
  aUpdate.AskCount := 0;
  vData := False;
  vSnapshot := False;
  vScan.Init(aText);
  if not vScan.BeginObject then
    Exit;
  vFirst := True;
  repeat
    case vScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Match('type') then
    begin
      vOK := vScan.ReadString(vValue);
      vSnapshot := vOK and vValue.Match('snapshot');
    end
    else if vKey.Match('ts') then
      vOK := vScan.ReadInt64(aUpdate.EventTime)
    else if vKey.Match('cts') then
      vOK := vScan.ReadInt64(aUpdate.MatchTime)
    else if vKey.Match('data') then
    begin
      vOK := (not vData) and DoReadBookData(vScan, aMarket, aUpdate);
      vData := vOK;
    end
    else
      vOK := vScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  if not(vData and vScan.Finish) then
    Exit;
  // ... u = 1: a snapshot sent again after a service restart
  aUpdate.IsSnapshot := vSnapshot or (aUpdate.UpdateId = 1);
  Result := True;
end;

function DoReadTrade(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderBybitMarket;
  out aTrade: TsgcTraderBybitTrade): Boolean;
const
  CS_T = 1;
  CS_TAKER = 2;
  CS_V = 4;
  CS_P = 8;
  CS_S = 16;
  CS_I = 32;
  CS_BT = 64;
var
  vKey, vValue: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
  vSeen: Cardinal;
begin
  Result := False;
  vSeen := 0;
  aTrade.IdLen := 0;
  aTrade.BlockTrade := False;
  if not aScan.BeginObject then
    Exit;
  vFirst := True;
  repeat
    case aScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if DoKeyIs(vKey, 'T') then
      vOK := DoMark(vSeen, CS_T) and aScan.ReadInt64(aTrade.time)
    else if DoKeyIs(vKey, 'S') then
    begin
      vOK := DoMark(vSeen, CS_TAKER) and aScan.ReadString(vValue);
      if vOK then
      begin
        if vValue.Match('Buy') then
          aTrade.Side := tsBuy
        else if vValue.Match('Sell') then
          aTrade.Side := tsSell
        else
          vOK := False;
      end;
    end
    else if DoKeyIs(vKey, 'v') then
      vOK := DoMark(vSeen, CS_V) and aScan.ReadText(vValue) and
        vValue.TryToTicks(aMarket.Qty, aTrade.QtyLots)
    else if DoKeyIs(vKey, 'p') then
      vOK := DoMark(vSeen, CS_P) and aScan.ReadText(vValue) and
        vValue.TryToTicks(aMarket.price, aTrade.PriceTicks)
    else if DoKeyIs(vKey, 's') then
      vOK := DoMark(vSeen, CS_S) and aScan.ReadString(vValue) and
        vValue.Match(aMarket.NativeSymbol)
    else if DoKeyIs(vKey, 'i') then
    begin
      vOK := DoMark(vSeen, CS_I) and aScan.ReadString(vValue) and
        vValue.Unescape(@aTrade.IdChars[0], CS_SGCTRADER_BYBIT_TRADE_ID_MAX,
        aTrade.IdLen);
    end
    else if vKey.Match('BT') then
      vOK := DoMark(vSeen, CS_BT) and aScan.ReadBoolean(aTrade.BlockTrade)
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := DoHas(vSeen, CS_T or CS_TAKER or CS_V or CS_P);
end;

function sgcTraderBybitWSParseTrades(const aText: string;
  const aMarket: TsgcTraderBybitMarket;
  var aTrades: TsgcTraderBybitTrades): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey: TsgcTraderJSONScanRange;
  vFirst, vItem, vOK, vData: Boolean;
begin
  Result := False;
  aTrades.EventTime := 0;
  aTrades.Count := 0;
  vData := False;
  vScan.Init(aText);
  if not vScan.BeginObject then
    Exit;
  vFirst := True;
  repeat
    case vScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Match('ts') then
      vOK := vScan.ReadInt64(aTrades.EventTime)
    else if vKey.Match('data') then
    begin
      if vData or not vScan.BeginArray then
        Exit;
      vData := True;
      vItem := True;
      repeat
        case vScan.NextElement(vItem) of
          jssError:
            Exit;
          jssEnd:
            Break;
        end;
        if aTrades.Count > High(aTrades.items) then
          SetLength(aTrades.items, Length(aTrades.items) * 2 + 8);
        if not DoReadTrade(vScan, aMarket, aTrades.items[aTrades.Count]) then
          Exit;
        Inc(aTrades.Count);
      until False;
      vOK := True;
    end
    else
      vOK := vScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := vData and vScan.Finish;
end;

function sgcTraderBybitToTrade(const aMarket: TsgcTraderBybitMarket;
  const aTrade: TsgcTraderBybitTrade): TsgcTraderTrade;
begin
  Result.symbol := aMarket.symbol;
  Result.TradeId := aTrade.Id;
  Result.price := TsgcTraderDecimal.FromTicks(aTrade.PriceTicks,
    aMarket.PriceTick);
  Result.Qty := TsgcTraderDecimal.FromTicks(aTrade.QtyLots, aMarket.LotStep);
  Result.Side := aTrade.Side;
  Result.time := aTrade.time;
end;

function DoReadCandle(var aScan: TsgcTraderJSONScan;
  out aCandle: TsgcTraderCandle): Boolean;
const
  CS_START = 1;
  CS_OPEN = 2;
  CS_HIGH = 4;
  CS_LOW = 8;
  CS_CLOSE = 16;
  CS_VOLUME = 32;
  CS_CONFIRM = 64;
  CS_ALL = 127;
var
  vKey, vValue: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
  vSeen: Cardinal;
begin
  Result := False;
  vSeen := 0;
  if not aScan.BeginObject then
    Exit;
  vFirst := True;
  repeat
    case aScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Match('start') then
      vOK := DoMark(vSeen, CS_START) and aScan.ReadInt64(aCandle.OpenTime)
    else if vKey.Match('open') then
      vOK := DoMark(vSeen, CS_OPEN) and aScan.ReadText(vValue) and
        vValue.TryToDouble(aCandle.Open)
    else if vKey.Match('high') then
      vOK := DoMark(vSeen, CS_HIGH) and aScan.ReadText(vValue) and
        vValue.TryToDouble(aCandle.High)
    else if vKey.Match('low') then
      vOK := DoMark(vSeen, CS_LOW) and aScan.ReadText(vValue) and
        vValue.TryToDouble(aCandle.Low)
    else if vKey.Match('close') then
      vOK := DoMark(vSeen, CS_CLOSE) and aScan.ReadText(vValue) and
        vValue.TryToDouble(aCandle.Close)
    else if vKey.Match('volume') then
      vOK := DoMark(vSeen, CS_VOLUME) and aScan.ReadText(vValue) and
        vValue.TryToDouble(aCandle.Volume)
    else if vKey.Match('confirm') then
      vOK := DoMark(vSeen, CS_CONFIRM) and aScan.ReadBoolean(aCandle.Closed)
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := DoHas(vSeen, CS_ALL);
end;

function sgcTraderBybitWSParseKline(const aText: string;
  var aUpdate: TsgcTraderBybitKlineUpdate): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey, vTopic, vPart: TsgcTraderJSONScanRange;
  vFirst, vItem, vOK, vData, vInterval: Boolean;
begin
  Result := False;
  aUpdate.EventTime := 0;
  aUpdate.Count := 0;
  vData := False;
  vInterval := False;
  vScan.Init(aText);
  if not vScan.BeginObject then
    Exit;
  vFirst := True;
  repeat
    case vScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Match('topic') then
    begin
      vOK := vScan.ReadString(vTopic) and DoTopicPart(vTopic, 0, vPart) and
        vPart.Match('kline') and DoTopicPart(vTopic, 1, vPart) and
        DoToInterval(vPart, aUpdate.interval);
      vInterval := vOK;
    end
    else if vKey.Match('ts') then
      vOK := vScan.ReadInt64(aUpdate.EventTime)
    else if vKey.Match('data') then
    begin
      if vData or not vScan.BeginArray then
        Exit;
      vData := True;
      vItem := True;
      repeat
        case vScan.NextElement(vItem) of
          jssError:
            Exit;
          jssEnd:
            Break;
        end;
        if aUpdate.Count > High(aUpdate.Candles) then
          SetLength(aUpdate.Candles, Length(aUpdate.Candles) * 2 + 2);
        if not DoReadCandle(vScan, aUpdate.Candles[aUpdate.Count]) then
          Exit;
        Inc(aUpdate.Count);
      until False;
      vOK := True;
    end
    else
      vOK := vScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := vData and vInterval and vScan.Finish;
end;

function DoReadTickerData(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderBybitMarket;
  var aTicker: TsgcTraderBybitTicker): Boolean;
var
  vKey, vValue: TsgcTraderJSONScanRange;
  vFirst, vOK, vSymbol: Boolean;
  vField: Integer;
begin
  Result := False;
  vSymbol := False;
  if not aScan.BeginObject then
    Exit;
  vFirst := True;
  repeat
    case aScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Match('symbol') then
    begin
      vOK := (not vSymbol) and aScan.ReadString(vValue) and
        vValue.Match(aMarket.NativeSymbol);
      vSymbol := vOK;
    end
    else
    begin
      vField := DoTickerField(vKey);
      if vField < 0 then
        vOK := aScan.SkipValue
      else
        vOK := aScan.ReadText(vValue) and DoTickerApply(vField, vValue,
          aTicker);
    end;
    if not vOK then
      Exit;
  until False;
  Result := vSymbol;
end;

function sgcTraderBybitWSParseTicker(const aText: string;
  const aMarket: TsgcTraderBybitMarket;
  var aTicker: TsgcTraderBybitTicker): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey: TsgcTraderJSONScanRange;
  vFirst, vOK, vData: Boolean;
  vTicker: TsgcTraderBybitTicker;
  vTime: Int64;
begin
  Result := False;
  vTicker := aTicker;
  vTime := 0;
  vData := False;
  vScan.Init(aText);
  if not vScan.BeginObject then
    Exit;
  vFirst := True;
  repeat
    case vScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Match('ts') then
      vOK := vScan.ReadInt64(vTime)
    else if vKey.Match('data') then
    begin
      vOK := (not vData) and DoReadTickerData(vScan, aMarket, vTicker);
      vData := vOK;
    end
    else
      vOK := vScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  if not(vData and vScan.Finish) then
    Exit;
  if vTime <> 0 then
    vTicker.Ticker.time := vTime;
  vTicker.Ticker.symbol := aMarket.symbol;
  vTicker.Funding.symbol := aMarket.symbol;
  aTicker := vTicker;
  Result := True;
end;

{ ------------------------------------------------------------------------
  WebSocket private (System.JSON, never raise)
  ------------------------------------------------------------------------ }

{ the "data" array of a private message whose topic is aTopic or
  aTopic.<category> }
function DoPrivateData(aRoot: TJSONValue; const aTopic: string): TJSONArray;
var
  vObject: TJSONObject;
  vTopic: string;
begin
  vObject := DoObj(aRoot, aTopic);
  vTopic := DoStr(vObject, 'topic');
  if (vTopic <> aTopic) and not vTopic.StartsWith(aTopic + '.') then
    raise EsgcTraderBybit.CreateFmt('topic %s expected', [aTopic]);
  Result := DoArr(vObject.GetValue('data'), aTopic + ' data');
end;

{ False: another category, or a symbol not in the registry }
function DoItemInstrument(aItem: TJSONObject; const aBrokerId: string;
  aInstruments: TsgcTraderInstruments; out aCategory: TsgcTraderBybitCategory;
  out aNative: string; out aInstrument: TsgcTraderInstrument): Boolean;
begin
  aNative := DoStr(aItem, 'symbol');
  Result := sgcTraderBybitToCategory(DoStrOpt(aItem, 'category', ''), aCategory)
    and (aInstruments <> nil) and aInstruments.TryGetByNative(aBrokerId,
    DoKindOf(aCategory), aNative, aInstrument);
end;

procedure DoOrderOf(aItem: TJSONObject; const aInstrument: TsgcTraderInstrument;
  var aOrder: TsgcTraderBybitOrder; var aUnknown: TsgcTraderBybitUnknownSet);
var
  vText: string;
begin
  aOrder.order.ClientOrderId := DoStrOpt(aItem, 'orderLinkId', '');
  aOrder.order.ExchangeOrderId := DoStr(aItem, 'orderId');
  aOrder.order.symbol := aInstrument.symbol.ToString;
  aOrder.order.Side := DoSide(aItem);
  if not sgcTraderBybitToOrderType(DoStr(aItem, 'orderType'),
    DoStrOpt(aItem, 'stopOrderType', ''), aOrder.order.OrderType) then
    Include(aUnknown, byuOrderType);
  if not sgcTraderBybitToTimeInForce(DoStrOpt(aItem, 'timeInForce', ''),
    aOrder.order.TimeInForce) then
    Include(aUnknown, byuTimeInForce);
  if not sgcTraderBybitToOrderStatus(DoStr(aItem, 'orderStatus'),
    aOrder.order.Status) then
    Include(aUnknown, byuStatus);
  if aOrder.order.OrderType in [totLimit, totStopLimit, totTakeProfitLimit] then
  begin
    aOrder.order.price := DoOnGrid(DoDecOpt(aItem, 'price'),
      aInstrument.PriceTick, 'price');
    aOrder.order.Qty := DoOnGrid(DoDec(aItem, 'qty'),
      aInstrument.LotStep, 'qty');
  end
  else
  begin
    aOrder.order.price := TsgcTraderDecimal.Zero;
    aOrder.order.Qty := DoDec(aItem, 'qty');
  end;
  aOrder.order.StopPrice := DoOnGrid(DoDecOpt(aItem, 'triggerPrice'),
    aInstrument.PriceTick, 'triggerPrice');
  aOrder.order.FilledQty := DoOnGrid(DoDecOpt(aItem, 'cumExecQty'),
    aInstrument.LotStep, 'cumExecQty');
  aOrder.order.AvgFillPrice := DoDecOpt(aItem, 'avgPrice');
  aOrder.order.ReduceOnly := DoBoolOpt(aItem, 'reduceOnly');
  aOrder.order.CreateTime := DoIntOpt(aItem, 'createdTime');
  aOrder.order.UpdateTime := DoIntOpt(aItem, 'updatedTime');
  vText := DoStrOpt(aItem, 'rejectReason', '');
  if vText <> CS_NO_ERROR then
    aOrder.order.RejectReason := vText;
  aOrder.PositionIdx := Integer(DoIntOpt(aItem, 'positionIdx'));
  aOrder.CumExecFee := DoDecOpt(aItem, 'cumExecFee');
  aOrder.FeeCurrency := DoStrOpt(aItem, 'feeCurrency', '');
end;

function sgcTraderBybitWSParseOrders(const aText, aBrokerId: string;
  aInstruments: TsgcTraderInstruments;
  out aOrders: TArray<TsgcTraderBybitOrder>; out aSkipped: Integer;
  var aUnknown: TsgcTraderBybitUnknownSet): Boolean;
var
  vRoot: TJSONValue;
  vData: TJSONArray;
  vItem: TJSONObject;
  vInstrument: TsgcTraderInstrument;
  vCategory: TsgcTraderBybitCategory;
  vNative: string;
  i, vCount: Integer;
begin
  Result := False;
  aOrders := nil;
  aSkipped := 0;
  vRoot := TJSONValue.ParseJSONValue(aText, True);
  if vRoot = nil then
    Exit;
  try
    try
      vData := DoPrivateData(vRoot, 'order');
      SetLength(aOrders, vData.Count);
      vCount := 0;
      for i := 0 to vData.Count - 1 do
      begin
        vItem := DoObj(vData.items[i], 'order item');
        if not DoItemInstrument(vItem, aBrokerId, aInstruments, vCategory,
          vNative, vInstrument) then
        begin
          Inc(aSkipped);
          Continue;
        end;
        aOrders[vCount] := Default (TsgcTraderBybitOrder);
        aOrders[vCount].category := vCategory;
        aOrders[vCount].NativeSymbol := vNative;
        DoOrderOf(vItem, vInstrument, aOrders[vCount], aUnknown);
        Inc(vCount);
      end;
      SetLength(aOrders, vCount);
      Result := True;
    except
      on Exception do
        Result := False;
    end;
  finally
    vRoot.Free;
  end;
  if not Result then
  begin
    aOrders := nil;
    aSkipped := 0;
  end;
end;

function DoIsFillType(const aExecType: string): Boolean;
var
  i: Integer;
begin
  for i := Low(CS_FILL_TYPES) to High(CS_FILL_TYPES) do
    if aExecType = CS_FILL_TYPES[i] then
      Exit(True);
  Result := False;
end;

procedure DoExecutionOf(aItem: TJSONObject;
  const aInstrument: TsgcTraderInstrument;
  var aExecution: TsgcTraderBybitExecution);
var
  vFill: Boolean;
begin
  aExecution.ExecType := DoStr(aItem, 'execType');
  aExecution.Fill.TradeId := DoStr(aItem, 'execId');
  aExecution.Fill.ExchangeOrderId := DoStrOpt(aItem, 'orderId', '');
  aExecution.Fill.ClientOrderId := DoStrOpt(aItem, 'orderLinkId', '');
  aExecution.Fill.symbol := aInstrument.symbol.ToString;
  aExecution.Fill.Side := DoSide(aItem);
  aExecution.Fill.price := DoDec(aItem, 'execPrice');
  aExecution.Fill.Qty := DoDec(aItem, 'execQty');
  vFill := DoIsFillType(aExecution.ExecType) and (aExecution.Fill.Qty.Sign > 0);
  if vFill then
  begin
    // ... a trade is on the grid; a funding price is the mark price
    DoOnGrid(aExecution.Fill.price, aInstrument.PriceTick, 'execPrice');
    DoOnGrid(aExecution.Fill.Qty, aInstrument.LotStep, 'execQty');
  end;
  aExecution.HasFill := vFill;
  aExecution.Fill.Fee := DoDecOpt(aItem, 'execFee');
  aExecution.Fill.FeeAsset := DoStrOpt(aItem, 'feeCurrency', '');
  if aExecution.Fill.FeeAsset = '' then
  begin
    if aExecution.category = bycLinear then
      aExecution.Fill.FeeAsset := aInstrument.symbol.Settle
    else if aExecution.Fill.Side = tsBuy then
      aExecution.Fill.FeeAsset := aInstrument.symbol.Base
    else
      aExecution.Fill.FeeAsset := aInstrument.symbol.Quote;
  end;
  aExecution.Fill.IsMaker := DoBoolOpt(aItem, 'isMaker');
  aExecution.Fill.time := DoInt(aItem, 'execTime');
  aExecution.FeeRate := DoDecOpt(aItem, 'feeRate');
  aExecution.LeavesQty := DoDecOpt(aItem, 'leavesQty');
  aExecution.Seq := DoIntOpt(aItem, 'seq');
end;

function sgcTraderBybitWSParseExecutions(const aText, aBrokerId: string;
  aInstruments: TsgcTraderInstruments;
  out aExecutions: TArray<TsgcTraderBybitExecution>;
  out aSkipped: Integer): Boolean;
var
  vRoot: TJSONValue;
  vData: TJSONArray;
  vItem: TJSONObject;
  vInstrument: TsgcTraderInstrument;
  vCategory: TsgcTraderBybitCategory;
  vNative: string;
  i, vCount: Integer;
begin
  Result := False;
  aExecutions := nil;
  aSkipped := 0;
  vRoot := TJSONValue.ParseJSONValue(aText, True);
  if vRoot = nil then
    Exit;
  try
    try
      vData := DoPrivateData(vRoot, 'execution');
      SetLength(aExecutions, vData.Count);
      vCount := 0;
      for i := 0 to vData.Count - 1 do
      begin
        vItem := DoObj(vData.items[i], 'execution item');
        if not DoItemInstrument(vItem, aBrokerId, aInstruments, vCategory,
          vNative, vInstrument) then
        begin
          Inc(aSkipped);
          Continue;
        end;
        aExecutions[vCount] := Default (TsgcTraderBybitExecution);
        aExecutions[vCount].category := vCategory;
        aExecutions[vCount].NativeSymbol := vNative;
        DoExecutionOf(vItem, vInstrument, aExecutions[vCount]);
        Inc(vCount);
      end;
      SetLength(aExecutions, vCount);
      Result := True;
    except
      on Exception do
        Result := False;
    end;
  finally
    vRoot.Free;
  end;
  if not Result then
  begin
    aExecutions := nil;
    aSkipped := 0;
  end;
end;

procedure DoPositionOf(aItem: TJSONObject; const aBrokerId: string;
  aInstruments: TsgcTraderInstruments; var aPosition: TsgcTraderBybitPosition);
var
  vInstrument: TsgcTraderInstrument;
  vSide: string;
  vKnown: Boolean;
begin
  aPosition.NativeSymbol := DoStr(aItem, 'symbol');
  vKnown := (aInstruments <> nil) and aInstruments.TryGetByNative(aBrokerId,
    tmkLinearPerp, aPosition.NativeSymbol, vInstrument);
  if vKnown then
    aPosition.position.symbol := vInstrument.symbol.ToString;
  aPosition.position.Qty := DoDec(aItem, 'size');
  if vKnown then
    DoOnGrid(aPosition.position.Qty, vInstrument.LotStep, 'size');
  vSide := DoStrOpt(aItem, 'side', '');
  if vSide = 'Sell' then
    aPosition.position.Qty := aPosition.position.Qty.Negate
  else if (vSide <> 'Buy') and (vSide <> '') and (vSide <> 'None') then
    raise EsgcTraderBybit.Create('"side": Buy, Sell or blank expected');
  if aItem.GetValue('entryPrice') <> nil then
    aPosition.position.EntryPrice := DoDecOpt(aItem, 'entryPrice')
  else
    aPosition.position.EntryPrice := DoDecOpt(aItem, 'avgPrice');
  aPosition.position.MarkPrice := DoDecOpt(aItem, 'markPrice');
  aPosition.position.LiquidationPrice := DoDecOpt(aItem, 'liqPrice');
  aPosition.position.UnrealizedPnL := DoDoubleOpt(aItem, 'unrealisedPnl');
  aPosition.position.Margin := DoDoubleOpt(aItem, 'positionIM');
  aPosition.MaintMargin := DoDoubleOpt(aItem, 'positionMM');
  aPosition.Leverage := DoDecOpt(aItem, 'leverage');
  aPosition.position.Leverage := Trunc(aPosition.Leverage.ToDouble);
  // ... tradeMode 1 is isolated margin, 0 cross margin
  if DoIntOpt(aItem, 'tradeMode') = 1 then
    aPosition.position.MarginMode := tmmIsolated
  else
    aPosition.position.MarginMode := tmmCross;
  aPosition.position.UpdateTime := DoIntOpt(aItem, 'updatedTime');
  aPosition.PositionIdx := Integer(DoIntOpt(aItem, 'positionIdx'));
  aPosition.CumRealisedPnl := DoDecOpt(aItem, 'cumRealisedPnl');
  aPosition.Seq := DoIntOpt(aItem, 'seq');
end;

function sgcTraderBybitWSParsePositions(const aText, aBrokerId: string;
  aInstruments: TsgcTraderInstruments;
  out aPositions: TArray<TsgcTraderBybitPosition>;
  out aSkipped: Integer): Boolean;
var
  vRoot: TJSONValue;
  vData: TJSONArray;
  vItem: TJSONObject;
  i, vCount: Integer;
begin
  Result := False;
  aPositions := nil;
  aSkipped := 0;
  vRoot := TJSONValue.ParseJSONValue(aText, True);
  if vRoot = nil then
    Exit;
  try
    try
      vData := DoPrivateData(vRoot, 'position');
      SetLength(aPositions, vData.Count);
      vCount := 0;
      for i := 0 to vData.Count - 1 do
      begin
        vItem := DoObj(vData.items[i], 'position item');
        // ... positions exist for linear only (spot has none)
        if DoStrOpt(vItem, 'category', '') <> CS_CATEGORY[bycLinear] then
        begin
          Inc(aSkipped);
          Continue;
        end;
        aPositions[vCount] := Default (TsgcTraderBybitPosition);
        DoPositionOf(vItem, aBrokerId, aInstruments, aPositions[vCount]);
        Inc(vCount);
      end;
      SetLength(aPositions, vCount);
      Result := True;
    except
      on Exception do
        Result := False;
    end;
  finally
    vRoot.Free;
  end;
  if not Result then
  begin
    aPositions := nil;
    aSkipped := 0;
  end;
end;

function sgcTraderBybitWSParseWallet(const aText: string;
  out aCoins: TArray<TsgcTraderBybitCoin>): Boolean;
var
  vRoot: TJSONValue;
  vData, vList: TJSONArray;
  vAccount, vItem: TJSONObject;
  vType: string;
  i, j, vCount: Integer;
begin
  Result := False;
  aCoins := nil;
  vRoot := TJSONValue.ParseJSONValue(aText, True);
  if vRoot = nil then
    Exit;
  try
    try
      vData := DoPrivateData(vRoot, 'wallet');
      vCount := 0;
      for i := 0 to vData.Count - 1 do
      begin
        vAccount := DoObj(vData.items[i], 'wallet item');
        vType := DoStrOpt(vAccount, 'accountType', '');
        vList := DoArr(vAccount.GetValue('coin'), 'wallet coin');
        SetLength(aCoins, vCount + vList.Count);
        for j := 0 to vList.Count - 1 do
        begin
          vItem := DoObj(vList.items[j], 'wallet coin item');
          aCoins[vCount] := Default (TsgcTraderBybitCoin);
          aCoins[vCount].AccountType := vType;
          aCoins[vCount].Balance.Asset := DoStr(vItem, 'coin');
          aCoins[vCount].WalletBalance := DoDecOpt(vItem, 'walletBalance');
          aCoins[vCount].Equity := DoDecOpt(vItem, 'equity');
          aCoins[vCount].UnrealisedPnl := DoDoubleOpt(vItem, 'unrealisedPnl');
          aCoins[vCount].Balance.Locked := DoDecOpt(vItem, 'locked') +
            DoDecOpt(vItem, 'totalOrderIM') +
            DoDecOpt(vItem, 'totalPositionIM');
          aCoins[vCount].Balance.Free := aCoins[vCount].WalletBalance -
            aCoins[vCount].Balance.Locked - DoDecOpt(vItem, 'bonus');
          if aCoins[vCount].Balance.Free.Sign < 0 then
            aCoins[vCount].Balance.Free := TsgcTraderDecimal.Zero;
          Inc(vCount);
        end;
      end;
      SetLength(aCoins, vCount);
      Result := True;
    except
      on Exception do
        Result := False;
    end;
  finally
    vRoot.Free;
  end;
  if not Result then
    aCoins := nil;
end;

end.
