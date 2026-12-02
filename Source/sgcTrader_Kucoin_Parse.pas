{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Kucoin_Parse;

{$I sgcVer.inc}
{ KuCoin Classic API parse layer (public half): pure functions (no I/O, no
  broker state) that turn the Classic REST answers and the public WebSocket
  messages of spot and the USDT linear perpetuals into the unified records of
  sgcTrader_Types.

  Venue reference: https://www.kucoin.com/docs-new/ (markdown edition, read
  2026-11-26), pages rest/spot-trading/market-data/get-all-symbols,
  get-klines and get-full-orderbook, rest/futures-trading/market-data/
  get-symbol, get-klines and get-full-orderbook, the WebSocket topic pages
  3470068w0 (spot level2), 3470082w0 (futures level2), 3470063w0 (spot
  ticker), 3470072w0 (spot match), 3470071w0 (spot candles), 3470080w0
  (futures tickerV2), 3470081w0 (futures ticker V1), 3470084w0 (futures
  execution), 3470086w0 (futures limitCandle) and 3470087w0 (futures
  instrument).

  REST (cold path, System.JSON, raise EsgcTraderKucoin on a code other than
  200000 or a malformed body). Numbers are read as the text of their JSON
  token (the futures contracts and books send JSON numbers), never through
  a float; an exponent form (7.6e-05) is written out as plain decimals.
  - Spot symbols (GET /api/v2/symbols): BTC-USDT is BTC/USDT; tick
  priceIncrement, lot baseIncrement, min baseMinSize, max baseMaxSize, min
  notional minFunds, enableTrading False is halted.
  - Futures contracts (GET /api/v1/contracts/active): only type FFWCSX, not
  inverse, settled in USDT, marketStage NORMAL and assetClass CRYPTO are
  kept (the others are skipped and counted). The base is
  displayBaseCurrency with XBT mapped to BTC (XBTUSDTM is BTC/USDT:USDT).
  Quantities are in base units: ContractSize is the multiplier, LotStep and
  MinQty are lotSize times the multiplier, so a book level of n contracts
  is n div lotSize lots on both grids.
  - Candles: spot rows [time s, open, close, high, low, volume, turnover]
  newest first; futures rows [time ms, open, high, low, close, volume in
  contracts, turnover] oldest first. Both are returned oldest first.

  WebSocket
  - sgcTraderKucoinRoute: kind of message (welcome, ack, pong, error or the
  subject of a topic message), market and native symbol from the topic.
  - Book: spot trade.l2update carries sequenceStart and sequenceEnd and every
  row its own sequence; the rows whose sequence is not above aLastId (the
  last id of the book) are dropped and counted in StaleRows, price 0 rows
  only move the sequence. Futures level2 carries one change "price,side,
  size" and its sequence: FirstId = LastId = sequence. Pass Slice(Bids,
  BidCount), Slice(Asks, AskCount) and SeqInfo to a bspBinanceSpot book.
  - Trades, tickers, candles, mark price and funding: one item per message;
  futures sizes are contracts and are returned in base units. }

interface

uses
  System.SysUtils, System.Generics.Collections, System.JSON,
  // sgc
  sgcTrader_Decimal, sgcTrader_Types, sgcTrader_Candles, sgcTrader_OrderBook,
  sgcTrader_JSONScan;

const
  CS_SGCTRADER_KUCOIN_OK = '200000';
  { the public default spot fees (fee category 1, non VIP) }
  CS_SGCTRADER_KUCOIN_SPOT_MAKER_FEE = '0.001';
  CS_SGCTRADER_KUCOIN_SPOT_TAKER_FEE = '0.001';
  { funding period when the contract does not state one: 8 h }
  CS_SGCTRADER_KUCOIN_FUNDING_PERIOD_MS = 28800000;

type
  EsgcTraderKucoin = class(Exception);

  TsgcTraderKucoinEvent = (keUnknown, keWelcome, keAck, kePong, keError,
    keLevel2, keMatch, keTicker, keCandle, keMark, keFunding, keOrder,
    keBalance, keWallet, kePosition);

  TsgcTraderKucoinRoute = record
    Event: TsgcTraderKucoinEvent;
    { the topic is a futures one (/contractMarket, /contract) }
    Futures: Boolean;
    { the native symbol of the topic (BTC-USDT, XBTUSDTM) }
    NativeSymbol: string;
    { candles: the interval of the topic suffix }
    Interval: TsgcTraderInterval;
    IntervalKnown: Boolean;
    Id: string;
  end;

  TsgcTraderKucoinFunding = record
    Funding: TsgcTraderFunding;
    PeriodMs: Int64;
  end;

  TsgcTraderKucoinInstruments = record
    Instruments: TArray<TsgcTraderInstrument>;
    { futures: the funding of each kept contract }
    Funding: TArray<TsgcTraderKucoinFunding>;
    Skipped: Integer;
  end;

  TsgcTraderKucoinMarket = record
    Futures: Boolean;
    NativeSymbol: string;
    Symbol: string;
    PriceTick: TsgcTraderDecimal;
    LotStep: TsgcTraderDecimal;
    { 1 for spot; the multiplier of a contract }
    ContractSize: TsgcTraderDecimal;
    { futures: contracts per lot step }
    LotSize: Int64;
    Price: TsgcTraderJSONScanGrid;
    Qty: TsgcTraderJSONScanGrid;
    { False when the instrument has no native symbol or no valid grid }
    function Init(const aInstrument: TsgcTraderInstrument): Boolean;
    { n contracts in base units }
    function ContractsToBase(aContracts: Int64): TsgcTraderDecimal;
  end;

  TsgcTraderKucoinBookUpdate = record
    EventTime: Int64;
    FirstId: Int64;
    LastId: Int64;
    Bids: TArray<TsgcTraderBookLevel>;
    Asks: TArray<TsgcTraderBookLevel>;
    BidCount: Integer;
    AskCount: Integer;
    { spot rows dropped because their sequence is not above aLastId }
    StaleRows: Integer;
    procedure Init(aCapacity: Integer);
    function SeqInfo: TsgcTraderBookSeqInfo;
  end;

  { venue maps }
  { spot candle type and futures topic suffix ("1min" ... "1month"); empty
    when the market has no such interval }
function sgcTraderKucoinIntervalName(aInterval: TsgcTraderInterval;
  aFutures: Boolean): string;
function sgcTraderKucoinToInterval(const S: string;
  out aInterval: TsgcTraderInterval): Boolean;
{ futures REST granularity in minutes; 0 when not offered }
function sgcTraderKucoinGranularity(aInterval: TsgcTraderInterval): Integer;
{ XBT is BTC; the other assets are kept }
function sgcTraderKucoinUnifiedAsset(const aCurrency: string): string;
{ True for a body whose code is not 200000; never raises }
function sgcTraderKucoinParseError(const aBody: string; out aCode: string;
  out aMsg: string): Boolean;

{ REST }
function sgcTraderKucoinParseSpotSymbols(const aBody, aBrokerId: string)
  : TsgcTraderKucoinInstruments;
function sgcTraderKucoinParseContracts(const aBody, aBrokerId: string)
  : TsgcTraderKucoinInstruments;
{ oldest first; a candle is closed when its open time plus the interval is
  not after aNowMs }
function sgcTraderKucoinParseCandles(const aBody: string;
  const aMarket: TsgcTraderKucoinMarket; aInterval: TsgcTraderInterval;
  aNowMs: Int64): TArray<TsgcTraderCandle>;
{ spot level2_100 and futures level2/snapshot }
procedure sgcTraderKucoinParseSnapshot(const aBody: string;
  const aMarket: TsgcTraderKucoinMarket; out aSeq: Int64;
  out aBids, aAsks: TArray<TsgcTraderBookLevel>; out aTime: Int64);

{ WebSocket public }
{ False only for malformed JSON; an unknown message gives keUnknown }
function sgcTraderKucoinRoute(const aText: string;
  out aRoute: TsgcTraderKucoinRoute): Boolean;
function sgcTraderKucoinWSParseLevel2(const aText: string;
  const aMarket: TsgcTraderKucoinMarket; aLastId: Int64;
  var aUpdate: TsgcTraderKucoinBookUpdate): Boolean;
function sgcTraderKucoinWSParseMatch(const aText: string;
  const aMarket: TsgcTraderKucoinMarket; out aTrade: TsgcTraderTrade): Boolean;
{ merges the fields present into aTicker; Time is the message time; price
  (spot ticker, futures ticker V1) is the last trade price }
function sgcTraderKucoinWSParseTicker(const aText: string;
  const aMarket: TsgcTraderKucoinMarket; var aTicker: TsgcTraderTicker)
  : Boolean;
function sgcTraderKucoinWSParseCandle(const aText: string;
  const aMarket: TsgcTraderKucoinMarket; aInterval: TsgcTraderInterval;
  out aCandle: TsgcTraderCandle; out aTime: Int64): Boolean;
{ mark.index.price and funding.rate merged into aFunding }
function sgcTraderKucoinWSParseInstrument(const aText: string;
  var aFunding: TsgcTraderFunding; out aTime: Int64): Boolean;

type
  { --- private half (phase 8, p8k2) ---
    Doc pages (www.kucoin.com/docs-new, read 2026-11-26): authentication,
    3470073w0 (spot tradeOrdersV2), 3470075w0 (account balance), 3470090w0
    (futures tradeOrders), 3470092w0 (futures wallet), 3470093w0 (futures
    positionAll), rest/spot-trading/orders (add-order, modify-order,
    cancel-all-orders, get-order-by-clientoid), rest/futures-trading/orders
    (add-order). Order and fill rows keep the native symbol and the venue
    units (contracts for futures): the adapter maps them. }
  TsgcTraderKucoinOrder = record
    Order: TsgcTraderOrder;
    { the order push of a match: Fill holds the trade without its fee (the
      push has none) }
    IsMatch: Boolean;
    Fill: TsgcTraderFill;
    { lots of a futures order and of its match (Order.Qty and FilledQty are
      left zero for futures) }
    Lots: Int64;
    FilledLots: Int64;
    MatchLots: Int64;
    MarginMode: string;
  end;

  TsgcTraderKucoinPosition = record
    { Symbol is the native symbol; Qty is set by the adapter }
    Position: TsgcTraderPosition;
    Contracts: Int64;
    { BOTH (one way), LONG or SHORT (hedge mode); empty when not sent }
    PositionSide: string;
  end;

  TsgcTraderKucoinFee = record
    NativeSymbol: string;
    Maker: TsgcTraderDecimal;
    Taker: TsgcTraderDecimal;
  end;

  { the asset of the futures account balance, kept apart from the spot
    balance of the same currency }
function sgcTraderKucoinFuturesAsset(const aCurrency: string): string;
{ order pushes of /spotMarket/tradeOrdersV2 and /contractMarket/tradeOrders }
function sgcTraderKucoinWSParseOrder(const aText: string;
  out aOrder: TsgcTraderKucoinOrder): Boolean;
{ /account/balance: Free available, Locked hold }
function sgcTraderKucoinWSParseBalance(const aText: string;
  out aBalance: TsgcTraderBalance): Boolean;
{ /contractAccount/wallet walletBalance.change: Free availableBalance,
  Locked equity minus availableBalance }
function sgcTraderKucoinWSParseWallet(const aText: string;
  out aBalance: TsgcTraderBalance): Boolean;
{ /contract/positionAll position.change }
function sgcTraderKucoinWSParsePosition(const aText: string;
  out aPosition: TsgcTraderKucoinPosition): Boolean;
{ REST, raise EsgcTraderKucoin for an error answer }
{ an order list: data (spot HF active orders) or data.items (futures) }
function sgcTraderKucoinParseOrders(const aBody: string; aFutures: Boolean)
  : TArray<TsgcTraderKucoinOrder>;
{ one order; False when data is null }
function sgcTraderKucoinParseOrder(const aBody: string; aFutures: Boolean;
  out aOrder: TsgcTraderKucoinOrder): Boolean;
{ data.symbols of GET /api/v1/hf/orders/active/symbols }
function sgcTraderKucoinParseActiveSymbols(const aBody: string): TArray<string>;
{ data.items of the spot HF fills and of the futures fills }
function sgcTraderKucoinParseFills(const aBody: string; aFutures: Boolean)
  : TArray<TsgcTraderKucoinOrder>;
{ the next page of the fills, empty for the last one: futures the next
  currentPage while currentPage is below totalPage, spot the lastId when
  aCount rows reached aLimit }
function sgcTraderKucoinParseFillsNext(const aBody: string; aFutures: Boolean;
  aCount, aLimit: Integer): string;
{ GET /api/v1/accounts?type=trade }
function sgcTraderKucoinParseAccounts(const aBody: string)
  : TArray<TsgcTraderBalance>;
{ GET /api/v1/account-overview: Free availableBalance, Locked accountEquity
  minus availableBalance }
function sgcTraderKucoinParseAccountOverview(const aBody: string)
  : TsgcTraderBalance;
{ GET /api/v1/positions }
function sgcTraderKucoinParsePositions(const aBody: string)
  : TArray<TsgcTraderKucoinPosition>;
{ GET /api/v2/position/getPositionMode: positionMode 1 is hedge mode }
function sgcTraderKucoinParsePositionMode(const aBody: string): Boolean;
{ the order id of a place (orderId) or modify (newOrderId) answer }
function sgcTraderKucoinParseOrderAck(const aBody: string;
  out aOrderId, aClientOid: string): Boolean;
{ GET /api/v1/trade-fees (spot) }
function sgcTraderKucoinParseFees(const aBody: string)
  : TArray<TsgcTraderKucoinFee>;
{ the code of a refused cancel means the order is unknown or already final }
function sgcTraderKucoinIsUnknownOrder(const aCode, aMsg: string): Boolean;
{ POST /api/v1/hf/orders; raises EsgcTraderKucoin for an order the venue
  cannot take (spot stop orders use another endpoint) }
function sgcTraderKucoinSpotOrderBody(const aOrder: TsgcTraderOrder;
  const aNativeSymbol: string): string;
{ POST /api/v1/orders (futures) with the size in lots; aMarginMode ISOLATED
  or CROSS, empty to let the venue use its default }
function sgcTraderKucoinFuturesOrderBody(const aOrder: TsgcTraderOrder;
  const aNativeSymbol: string; aLots: Int64; const aMarginMode: string;
  aLeverage: Integer): string;

implementation

const
  CS_SPOT_NAMES: array [TsgcTraderInterval] of string = ('', '1min', '3min',
    '5min', '15min', '30min', '1hour', '2hour', '4hour', '6hour', '12hour',
    '1day', '1week', '1month');
  CS_GRANULARITY: array [TsgcTraderInterval] of Integer = (0, 1, 0, 5, 15, 30,
    60, 120, 240, 0, 720, 1440, 10080, 0);

  { venue times come in s, ms or ns }
function DoMs(aValue: Int64): Int64;
begin
  if aValue > 100000000000000000 then
    Result := aValue div 1000000
  else if aValue > 100000000000000 then
    Result := aValue div 1000
  else if aValue < 100000000000 then
    Result := aValue * 1000
  else
    Result := aValue;
end;

function DoPlain(const S: string): string;
var
  p, e, vPoint, i: Integer;
  vMant, vSign: string;
begin
  p := Pos('e', LowerCase(S));
  if p = 0 then
    Exit(S);
  vMant := Copy(S, 1, p - 1);
  e := StrToIntDef(Copy(S, p + 1, MaxInt), 0);
  vSign := '';
  if (vMant <> '') and ((vMant[1] = '-') or (vMant[1] = '+')) then
  begin
    if vMant[1] = '-' then
      vSign := '-';
    Delete(vMant, 1, 1);
  end;
  i := Pos('.', vMant);
  if i = 0 then
    vPoint := Length(vMant)
  else
  begin
    vPoint := i - 1;
    Delete(vMant, i, 1);
  end;
  vPoint := vPoint + e;
  if vPoint <= 0 then
    Result := '0.' + StringOfChar('0', -vPoint) + vMant
  else if vPoint >= Length(vMant) then
    Result := vMant + StringOfChar('0', vPoint - Length(vMant))
  else
    Result := Copy(vMant, 1, vPoint) + '.' + Copy(vMant, vPoint + 1, MaxInt);
  Result := vSign + Result;
end;

function DoValueText(aValue: TJSONValue): string;
begin
  // ... Delphi 13: TJSONNumber is not a TJSONString; it keeps the text of
  // ... its token, only a number can carry an exponent
  if aValue is TJSONNumber then
    Result := DoPlain(TJSONNumber(aValue).Value)
  else if aValue is TJSONString then
    Result := TJSONString(aValue).Value
  else if aValue is TJSONBool then
    Result := LowerCase(BoolToStr(TJSONBool(aValue).AsBoolean, True))
  else
    Result := '';
end;

function DoText(aObject: TJSONObject; const aName: string): string;
begin
  Result := DoValueText(aObject.GetValue(aName));
end;

function DoDec(const S: string; out aValue: TsgcTraderDecimal): Boolean;
begin
  Result := (S <> '') and TsgcTraderDecimal.TryParse(DoPlain(S), aValue);
end;

function DoDecOf(aObject: TJSONObject; const aName: string): TsgcTraderDecimal;
begin
  if not DoDec(DoText(aObject, aName), Result) then
    Result := TsgcTraderDecimal.Zero;
end;

function DoFloat(const S: string): Double;
begin
  Result := StrToFloatDef(S, 0, TFormatSettings.Invariant);
end;

function DoEnvelope(const aBody: string): TJSONValue;
var
  vCode, vMsg: string;
begin
  Result := TJSONObject.ParseJSONValue(aBody);
  if not(Result is TJSONObject) then
  begin
    Result.Free;
    raise EsgcTraderKucoin.Create('KuCoin: malformed answer');
  end;
  vCode := DoText(TJSONObject(Result), 'code');
  if vCode <> CS_SGCTRADER_KUCOIN_OK then
  begin
    vMsg := DoText(TJSONObject(Result), 'msg');
    Result.Free;
    raise EsgcTraderKucoin.Create('KuCoin ' + vCode + ' ' + vMsg);
  end;
end;

function sgcTraderKucoinIntervalName(aInterval: TsgcTraderInterval;
  aFutures: Boolean): string;
begin
  if aFutures and (CS_GRANULARITY[aInterval] = 0) then
    Result := ''
  else
    Result := CS_SPOT_NAMES[aInterval];
end;

function sgcTraderKucoinToInterval(const S: string;
  out aInterval: TsgcTraderInterval): Boolean;
var
  i: TsgcTraderInterval;
begin
  for i := Low(TsgcTraderInterval) to High(TsgcTraderInterval) do
    if (CS_SPOT_NAMES[i] <> '') and (CS_SPOT_NAMES[i] = S) then
    begin
      aInterval := i;
      Exit(True);
    end;
  aInterval := ti1m;
  Result := False;
end;

function sgcTraderKucoinGranularity(aInterval: TsgcTraderInterval): Integer;
begin
  Result := CS_GRANULARITY[aInterval];
end;

function sgcTraderKucoinUnifiedAsset(const aCurrency: string): string;
begin
  Result := UpperCase(aCurrency);
  if Result = 'XBT' then
    Result := 'BTC';
end;

function sgcTraderKucoinParseError(const aBody: string; out aCode: string;
  out aMsg: string): Boolean;
var
  vRoot: TJSONValue;
begin
  aCode := '';
  aMsg := '';
  Result := False;
  vRoot := TJSONObject.ParseJSONValue(aBody);
  try
    if vRoot is TJSONObject then
    begin
      aCode := DoText(TJSONObject(vRoot), 'code');
      aMsg := DoText(TJSONObject(vRoot), 'msg');
      Result := (aCode <> '') and (aCode <> CS_SGCTRADER_KUCOIN_OK);
    end;
  finally
    vRoot.Free;
  end;
end;

{ TsgcTraderKucoinMarket }

function TsgcTraderKucoinMarket.Init(const aInstrument
  : TsgcTraderInstrument): Boolean;
begin
  Futures := aInstrument.Kind = tmkLinearPerp;
  NativeSymbol := aInstrument.NativeSymbol;
  Symbol := aInstrument.Symbol.ToString;
  PriceTick := aInstrument.PriceTick;
  LotStep := aInstrument.LotStep;
  ContractSize := aInstrument.ContractSize;
  if ContractSize.Sign <= 0 then
    ContractSize := TsgcTraderDecimal.Create(1);
  LotSize := 1;
  Result := (NativeSymbol <> '') and (PriceTick.Sign > 0) and (LotStep.Sign > 0)
    and Price.Init(PriceTick) and Qty.Init(LotStep);
  if Result and Futures then
    Result := LotStep.TryToTicks(ContractSize, LotSize) and (LotSize > 0);
end;

function TsgcTraderKucoinMarket.ContractsToBase(aContracts: Int64)
  : TsgcTraderDecimal;
begin
  Result := ContractSize.MulInt(aContracts);
end;

{ TsgcTraderKucoinBookUpdate }

procedure TsgcTraderKucoinBookUpdate.Init(aCapacity: Integer);
begin
  SetLength(Bids, aCapacity);
  SetLength(Asks, aCapacity);
  BidCount := 0;
  AskCount := 0;
end;

function TsgcTraderKucoinBookUpdate.SeqInfo: TsgcTraderBookSeqInfo;
begin
  Result := Default (TsgcTraderBookSeqInfo);
  Result.FirstId := FirstId;
  Result.LastId := LastId;
  Result.EventTime := EventTime;
end;

{ REST }

function DoKeepSymbol(const aBase, aQuote, aSettle: string;
  aKind: TsgcTraderMarketKind; out aSymbol: TsgcTraderSymbol): Boolean;
var
  vText: string;
begin
  vText := aBase + '/' + aQuote;
  if aKind = tmkLinearPerp then
    vText := vText + ':' + aSettle;
  Result := (aBase <> '') and (aQuote <> '') and
    TsgcTraderSymbol.TryParse(vText, aSymbol) and (aSymbol.Kind = aKind);
end;

function sgcTraderKucoinParseSpotSymbols(const aBody, aBrokerId: string)
  : TsgcTraderKucoinInstruments;
var
  vRoot, vData: TJSONValue;
  vItem: TJSONObject;
  vInstrument: TsgcTraderInstrument;
  i: Integer;
begin
  Result := Default (TsgcTraderKucoinInstruments);
  vRoot := DoEnvelope(aBody);
  try
    vData := TJSONObject(vRoot).GetValue('data');
    if not(vData is TJSONArray) then
      raise EsgcTraderKucoin.Create('KuCoin symbols: no data');
    for i := 0 to TJSONArray(vData).Count - 1 do
    begin
      if not(TJSONArray(vData).Items[i] is TJSONObject) then
      begin
        Inc(Result.Skipped);
        Continue;
      end;
      vItem := TJSONObject(TJSONArray(vData).Items[i]);
      vInstrument := Default (TsgcTraderInstrument);
      vInstrument.BrokerId := aBrokerId;
      vInstrument.Kind := tmkSpot;
      vInstrument.NativeSymbol := DoText(vItem, 'symbol');
      if not DoKeepSymbol(sgcTraderKucoinUnifiedAsset(DoText(vItem,
        'baseCurrency')), UpperCase(DoText(vItem, 'quoteCurrency')), '',
        tmkSpot, vInstrument.Symbol) or (vInstrument.NativeSymbol = '') or
        not DoDec(DoText(vItem, 'priceIncrement'), vInstrument.PriceTick) or
        not DoDec(DoText(vItem, 'baseIncrement'), vInstrument.LotStep) or
        (vInstrument.PriceTick.Sign <= 0) or (vInstrument.LotStep.Sign <= 0)
      then
      begin
        Inc(Result.Skipped);
        Continue;
      end;
      vInstrument.MinQty := DoDecOf(vItem, 'baseMinSize');
      vInstrument.MaxQty := DoDecOf(vItem, 'baseMaxSize');
      vInstrument.MinNotional := DoDecOf(vItem, 'minFunds');
      vInstrument.ContractSize := TsgcTraderDecimal.Create(1);
      if DoText(vItem, 'enableTrading') = 'true' then
        vInstrument.Status := tisTrading
      else
        vInstrument.Status := tisHalted;
      sgcTraderSetFees(vInstrument,
        TsgcTraderDecimal.Parse(CS_SGCTRADER_KUCOIN_SPOT_MAKER_FEE),
        TsgcTraderDecimal.Parse(CS_SGCTRADER_KUCOIN_SPOT_TAKER_FEE), True);
      Result.Instruments := Result.Instruments + [vInstrument];
    end;
  finally
    vRoot.Free;
  end;
end;

function DoContractStatus(const S: string): TsgcTraderInstrumentStatus;
begin
  if S = 'Open' then
    Result := tisTrading
  else if (S = 'Settled') or (S = 'Closed') then
    Result := tisDelisted
  else
    // ... Init, BeingSettled, Paused
    Result := tisHalted;
end;

function sgcTraderKucoinParseContracts(const aBody, aBrokerId: string)
  : TsgcTraderKucoinInstruments;
var
  vRoot, vData: TJSONValue;
  vItem: TJSONObject;
  vInstrument: TsgcTraderInstrument;
  vFunding: TsgcTraderKucoinFunding;
  vMultiplier, vMaker, vTaker: TsgcTraderDecimal;
  vLot, vMaxQty: Int64;
  vBase, vStage, vAsset: string;
  i: Integer;
begin
  Result := Default (TsgcTraderKucoinInstruments);
  vRoot := DoEnvelope(aBody);
  try
    vData := TJSONObject(vRoot).GetValue('data');
    if not(vData is TJSONArray) then
      raise EsgcTraderKucoin.Create('KuCoin contracts: no data');
    for i := 0 to TJSONArray(vData).Count - 1 do
    begin
      if not(TJSONArray(vData).Items[i] is TJSONObject) then
      begin
        Inc(Result.Skipped);
        Continue;
      end;
      vItem := TJSONObject(TJSONArray(vData).Items[i]);
      vStage := DoText(vItem, 'marketStage');
      vAsset := DoText(vItem, 'assetClass');
      // ... perpetual, linear, USDT settled, normal stage, crypto only
      if (DoText(vItem, 'type') <> 'FFWCSX') or
        (DoText(vItem, 'isInverse') = 'true') or
        (DoText(vItem, 'settleCurrency') <> 'USDT') or
        ((vStage <> '') and (vStage <> 'NORMAL')) or
        ((vAsset <> '') and (vAsset <> 'CRYPTO')) then
      begin
        Inc(Result.Skipped);
        Continue;
      end;
      vBase := DoText(vItem, 'displayBaseCurrency');
      if vBase = '' then
        vBase := DoText(vItem, 'baseCurrency');
      vInstrument := Default (TsgcTraderInstrument);
      vInstrument.BrokerId := aBrokerId;
      vInstrument.Kind := tmkLinearPerp;
      vInstrument.NativeSymbol := DoText(vItem, 'symbol');
      if not DoKeepSymbol(sgcTraderKucoinUnifiedAsset(vBase),
        UpperCase(DoText(vItem, 'quoteCurrency')), 'USDT', tmkLinearPerp,
        vInstrument.Symbol) or (vInstrument.NativeSymbol = '') or
        not DoDec(DoText(vItem, 'tickSize'), vInstrument.PriceTick) or
        not DoDec(DoText(vItem, 'multiplier'), vMultiplier) or
        (vInstrument.PriceTick.Sign <= 0) or (vMultiplier.Sign <= 0) or
        not TryStrToInt64(DoText(vItem, 'lotSize'), vLot) or (vLot <= 0) then
      begin
        Inc(Result.Skipped);
        Continue;
      end;
      vInstrument.ContractSize := vMultiplier;
      vInstrument.LotStep := vMultiplier.MulInt(vLot);
      vInstrument.MinQty := vInstrument.LotStep;
      if TryStrToInt64(DoText(vItem, 'maxOrderQty'), vMaxQty) then
        vInstrument.MaxQty := vMultiplier.MulInt(vMaxQty);
      vInstrument.MaxLeverage := StrToIntDef(DoText(vItem, 'maxLeverage'), 0);
      vInstrument.Status := DoContractStatus(DoText(vItem, 'status'));
      if DoDec(DoText(vItem, 'makerFeeRate'), vMaker) and
        DoDec(DoText(vItem, 'takerFeeRate'), vTaker) then
        sgcTraderSetFees(vInstrument, vMaker, vTaker, True);
      Result.Instruments := Result.Instruments + [vInstrument];
      vFunding := Default (TsgcTraderKucoinFunding);
      vFunding.Funding.Symbol := vInstrument.Symbol.ToString;
      vFunding.Funding.Rate := DoFloat(DoText(vItem, 'fundingFeeRate'));
      vFunding.Funding.NextTime :=
        StrToInt64Def(DoText(vItem, 'nextFundingRateDateTime'), 0);
      vFunding.Funding.MarkPrice := DoFloat(DoText(vItem, 'markPrice'));
      vFunding.Funding.IndexPrice := DoFloat(DoText(vItem, 'indexPrice'));
      vFunding.PeriodMs :=
        StrToInt64Def(DoText(vItem, 'currentFundingRateGranularity'), 0);
      if vFunding.PeriodMs <= 0 then
        vFunding.PeriodMs := CS_SGCTRADER_KUCOIN_FUNDING_PERIOD_MS;
      Result.Funding := Result.Funding + [vFunding];
    end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKucoinParseCandles(const aBody: string;
  const aMarket: TsgcTraderKucoinMarket; aInterval: TsgcTraderInterval;
  aNowMs: Int64): TArray<TsgcTraderCandle>;
var
  vRoot, vData: TJSONValue;
  vRow: TJSONArray;
  vCandle: TsgcTraderCandle;
  vLots: Int64;
  vStep: Int64;
  i, j, vCount: Integer;
begin
  Result := nil;
  vStep := sgcTraderIntervalMs(aInterval);
  vRoot := DoEnvelope(aBody);
  try
    vData := TJSONObject(vRoot).GetValue('data');
    if not(vData is TJSONArray) then
      raise EsgcTraderKucoin.Create('KuCoin candles: no data');
    vCount := TJSONArray(vData).Count;
    SetLength(Result, vCount);
    j := 0;
    for i := 0 to vCount - 1 do
    begin
      if not(TJSONArray(vData).Items[i] is TJSONArray) or
        (TJSONArray(TJSONArray(vData).Items[i]).Count < 6) then
        raise EsgcTraderKucoin.Create('KuCoin candles: malformed row');
      vRow := TJSONArray(TJSONArray(vData).Items[i]);
      vCandle := Default (TsgcTraderCandle);
      vCandle.OpenTime := DoMs(StrToInt64Def(DoValueText(vRow.Items[0]), 0));
      vCandle.Open := DoFloat(DoValueText(vRow.Items[1]));
      if aMarket.Futures then
      begin
        vCandle.High := DoFloat(DoValueText(vRow.Items[2]));
        vCandle.Low := DoFloat(DoValueText(vRow.Items[3]));
        vCandle.Close := DoFloat(DoValueText(vRow.Items[4]));
        // ... contracts
        if TryStrToInt64(DoValueText(vRow.Items[5]), vLots) then
          vCandle.Volume := aMarket.ContractsToBase(vLots).ToDouble
        else
          vCandle.Volume := DoFloat(DoValueText(vRow.Items[5])) *
            aMarket.ContractSize.ToDouble;
      end
      else
      begin
        vCandle.Close := DoFloat(DoValueText(vRow.Items[2]));
        vCandle.High := DoFloat(DoValueText(vRow.Items[3]));
        vCandle.Low := DoFloat(DoValueText(vRow.Items[4]));
        vCandle.Volume := DoFloat(DoValueText(vRow.Items[5]));
      end;
      vCandle.Closed := vCandle.OpenTime + vStep <= aNowMs;
      if vCandle.OpenTime <= 0 then
        raise EsgcTraderKucoin.Create('KuCoin candles: malformed time');
      Result[j] := vCandle;
      Inc(j);
    end;
  finally
    vRoot.Free;
  end;
  // ... spot answers newest first
  if (Length(Result) > 1) and (Result[0].OpenTime > Result[High(Result)
    ].OpenTime) then
    for i := 0 to Length(Result) div 2 - 1 do
    begin
      vCandle := Result[i];
      Result[i] := Result[High(Result) - i];
      Result[High(Result) - i] := vCandle;
    end;
end;

function DoSnapshotSide(aSide: TJSONValue;
  const aMarket: TsgcTraderKucoinMarket): TArray<TsgcTraderBookLevel>;
var
  vRow: TJSONArray;
  vText: string;
  vLots: Int64;
  i: Integer;
begin
  Result := nil;
  if not(aSide is TJSONArray) then
    Exit;
  SetLength(Result, TJSONArray(aSide).Count);
  for i := 0 to TJSONArray(aSide).Count - 1 do
  begin
    if not(TJSONArray(aSide).Items[i] is TJSONArray) or
      (TJSONArray(TJSONArray(aSide).Items[i]).Count < 2) then
      raise EsgcTraderKucoin.Create('KuCoin book: malformed level');
    vRow := TJSONArray(TJSONArray(aSide).Items[i]);
    vText := DoValueText(vRow.Items[0]);
    if not sgcTraderJSONScanToTicks(PChar(vText), Length(vText), aMarket.Price,
      Result[i].PriceTicks) then
      raise EsgcTraderKucoin.Create('KuCoin book: price off the grid ' + vText);
    vText := DoValueText(vRow.Items[1]);
    if aMarket.Futures then
    begin
      if not TryStrToInt64(vText, vLots) or (vLots mod aMarket.LotSize <> 0)
      then
        raise EsgcTraderKucoin.Create('KuCoin book: size off the grid '
          + vText);
      Result[i].QtyLots := vLots div aMarket.LotSize;
    end
    else if not sgcTraderJSONScanToTicks(PChar(vText), Length(vText),
      aMarket.Qty, Result[i].QtyLots) then
      raise EsgcTraderKucoin.Create('KuCoin book: size off the grid ' + vText);
  end;
end;

procedure sgcTraderKucoinParseSnapshot(const aBody: string;
  const aMarket: TsgcTraderKucoinMarket; out aSeq: Int64;
  out aBids, aAsks: TArray<TsgcTraderBookLevel>; out aTime: Int64);
var
  vRoot, vData: TJSONValue;
begin
  vRoot := DoEnvelope(aBody);
  try
    vData := TJSONObject(vRoot).GetValue('data');
    if not(vData is TJSONObject) or
      not TryStrToInt64(DoText(TJSONObject(vData), 'sequence'), aSeq) then
      raise EsgcTraderKucoin.Create('KuCoin book: no sequence');
    // ... spot "time" in ms, futures "ts" in ns
    aTime := StrToInt64Def(DoText(TJSONObject(vData), 'time'), 0);
    if aTime = 0 then
      aTime := StrToInt64Def(DoText(TJSONObject(vData), 'ts'), 0);
    aTime := DoMs(aTime);
    aBids := DoSnapshotSide(TJSONObject(vData).GetValue('bids'), aMarket);
    aAsks := DoSnapshotSide(TJSONObject(vData).GetValue('asks'), aMarket);
  finally
    vRoot.Free;
  end;
end;

{ WebSocket }

function sgcTraderKucoinRoute(const aText: string;
  out aRoute: TsgcTraderKucoinRoute): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey, vValue: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
  vType, vTopic, vSubject, vSuffix: string;
  p, u: Integer;
begin
  Result := False;
  aRoute := Default (TsgcTraderKucoinRoute);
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
      vOK := vScan.ReadText(vValue);
      vType := vValue.ToString;
    end
    else if vKey.Match('topic') then
    begin
      vOK := vScan.ReadText(vValue);
      vTopic := vValue.ToString;
    end
    else if vKey.Match('subject') then
    begin
      vOK := vScan.ReadText(vValue);
      vSubject := vValue.ToString;
    end
    else if vKey.Match('id') then
    begin
      vOK := vScan.ReadText(vValue);
      aRoute.Id := vValue.ToString;
    end
    else
      vOK := vScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  if not vScan.Finish then
    Exit;
  Result := True;
  if vType = 'welcome' then
    aRoute.Event := keWelcome
  else if vType = 'ack' then
    aRoute.Event := keAck
  else if vType = 'pong' then
    aRoute.Event := kePong
  else if vType = 'error' then
    aRoute.Event := keError;
  if vTopic = '' then
    Exit;
  aRoute.Futures := vTopic.StartsWith('/contract');
  p := Pos(':', vTopic);
  if p > 0 then
    aRoute.NativeSymbol := Copy(vTopic, p + 1, MaxInt);
  if (vSubject = 'trade.l2update') or (vSubject = 'level2') then
    aRoute.Event := keLevel2
  else if (vSubject = 'trade.l3match') or (vSubject = 'match') then
    aRoute.Event := keMatch
  else if (vSubject = 'trade.ticker') or (vSubject = 'ticker') or
    (vSubject = 'tickerV2') then
    aRoute.Event := keTicker
  else if (vSubject = 'trade.candles.update') or (vSubject = 'candle.stick')
  then
  begin
    aRoute.Event := keCandle;
    u := LastDelimiter('_', aRoute.NativeSymbol);
    if u > 0 then
    begin
      vSuffix := Copy(aRoute.NativeSymbol, u + 1, MaxInt);
      aRoute.NativeSymbol := Copy(aRoute.NativeSymbol, 1, u - 1);
      aRoute.IntervalKnown := sgcTraderKucoinToInterval(vSuffix,
        aRoute.Interval);
    end;
  end
  else if vSubject = 'mark.index.price' then
    aRoute.Event := keMark
  else if vSubject = 'funding.rate' then
    aRoute.Event := keFunding;
  // ... private topics
  if vTopic.StartsWith('/spotMarket/tradeOrders') or
    vTopic.StartsWith('/contractMarket/tradeOrders') then
    aRoute.Event := keOrder
  else if vTopic = '/account/balance' then
    aRoute.Event := keBalance
  else if vTopic = '/contractAccount/wallet' then
    aRoute.Event := keWallet
  else if vTopic.StartsWith('/contract/position') then
    aRoute.Event := kePosition;
end;

{ scans the members of the "data" object of a topic message: aProc reads the
  value of every member it knows and returns False for a malformed one; the
  other members are skipped }
type
  TsgcTraderKucoinMember = reference to function(var aScan: TsgcTraderJSONScan;
    const aKey: TsgcTraderJSONScanRange; out aKnown: Boolean): Boolean;

function DoScanData(const aText: string;
  const aProc: TsgcTraderKucoinMember): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey: TsgcTraderJSONScanRange;
  vFirst, vInner, vOK, vKnown, vData: Boolean;
begin
  Result := False;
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
    if vKey.Match('data') then
    begin
      if vData or not vScan.BeginObject then
        Exit;
      vData := True;
      vInner := True;
      repeat
        case vScan.NextMember(vInner, vKey) of
          jssError:
            Exit;
          jssEnd:
            Break;
        end;
        if not aProc(vScan, vKey, vKnown) then
          Exit;
        if not vKnown and not vScan.SkipValue then
          Exit;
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

function DoReadInt(var aScan: TsgcTraderJSONScan; out aValue: Int64): Boolean;
var
  vValue: TsgcTraderJSONScanRange;
begin
  Result := aScan.ReadText(vValue) and vValue.TryToInt64(aValue);
end;

function DoReadRows(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderKucoinMarket; aLastId: Int64;
  var aLevels: TArray<TsgcTraderBookLevel>; var aCount: Integer;
  var aStale: Integer): Boolean;
var
  vRow, vCol: Boolean;
  vPrice, vSize, vSeqText: TsgcTraderJSONScanRange;
  vSeq: Int64;
  vCols: Integer;
  vLevel: TsgcTraderBookLevel;
begin
  Result := False;
  if not aScan.BeginArray then
    Exit;
  vRow := True;
  repeat
    case aScan.NextElement(vRow) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if not aScan.BeginArray then
      Exit;
    vCol := True;
    vCols := 0;
    repeat
      case aScan.NextElement(vCol) of
        jssError:
          Exit;
        jssEnd:
          Break;
      end;
      case vCols of
        0:
          if not aScan.ReadText(vPrice) then
            Exit;
        1:
          if not aScan.ReadText(vSize) then
            Exit;
        2:
          if not aScan.ReadText(vSeqText) then
            Exit;
      else
        if not aScan.SkipValue then
          Exit;
      end;
      Inc(vCols);
    until False;
    if (vCols < 3) or not vSeqText.TryToInt64(vSeq) then
      Exit;
    // ... a row already in the book
    if vSeq <= aLastId then
    begin
      Inc(aStale);
      Continue;
    end;
    // ... price 0 only moves the sequence
    if vPrice.Match('0') then
      Continue;
    if not vPrice.TryToTicks(aMarket.Price, vLevel.PriceTicks) or
      not vSize.TryToTicks(aMarket.Qty, vLevel.QtyLots) then
      Exit;
    if aCount > High(aLevels) then
      SetLength(aLevels, Length(aLevels) * 2 + 8);
    aLevels[aCount] := vLevel;
    Inc(aCount);
  until False;
  Result := True;
end;

{ futures level2: "price,side,size", size in contracts }
function DoParseFuturesChange(const aChange: string;
  const aMarket: TsgcTraderKucoinMarket;
  var aUpdate: TsgcTraderKucoinBookUpdate): Boolean;
var
  p1, p2: Integer;
  vPrice, vSide, vSize: string;
  vLots: Int64;
  vLevel: TsgcTraderBookLevel;
begin
  Result := False;
  p1 := Pos(',', aChange);
  if p1 = 0 then
    Exit;
  p2 := Pos(',', aChange, p1 + 1);
  if p2 = 0 then
    Exit;
  vPrice := Copy(aChange, 1, p1 - 1);
  vSide := Copy(aChange, p1 + 1, p2 - p1 - 1);
  vSize := Copy(aChange, p2 + 1, MaxInt);
  if not sgcTraderJSONScanToTicks(PChar(vPrice), Length(vPrice), aMarket.Price,
    vLevel.PriceTicks) or not TryStrToInt64(vSize, vLots) or (vLots < 0) or
    (vLots mod aMarket.LotSize <> 0) then
    Exit;
  vLevel.QtyLots := vLots div aMarket.LotSize;
  aUpdate.FirstId := aUpdate.LastId;
  if vSide = 'buy' then
  begin
    if Length(aUpdate.Bids) = 0 then
      SetLength(aUpdate.Bids, 8);
    aUpdate.Bids[0] := vLevel;
    aUpdate.BidCount := 1;
  end
  else if vSide = 'sell' then
  begin
    if Length(aUpdate.Asks) = 0 then
      SetLength(aUpdate.Asks, 8);
    aUpdate.Asks[0] := vLevel;
    aUpdate.AskCount := 1;
  end
  else
    Exit;
  Result := True;
end;

function sgcTraderKucoinWSParseLevel2(const aText: string;
  const aMarket: TsgcTraderKucoinMarket; aLastId: Int64;
  var aUpdate: TsgcTraderKucoinBookUpdate): Boolean;
var
  vUpdate: ^TsgcTraderKucoinBookUpdate;
  vChange: string;
  vSeen: Boolean;
begin
  aUpdate.EventTime := 0;
  aUpdate.FirstId := 0;
  aUpdate.LastId := 0;
  aUpdate.BidCount := 0;
  aUpdate.AskCount := 0;
  aUpdate.StaleRows := 0;
  vUpdate := @aUpdate;
  vChange := '';
  vSeen := False;
  Result := DoScanData(aText,
    function(var aScan: TsgcTraderJSONScan; const aKey: TsgcTraderJSONScanRange;
      out aKnown: Boolean): Boolean
    var
      vValue: TsgcTraderJSONScanRange;
      vInner: Boolean;
      vSide: TsgcTraderJSONScanRange;
      vIsBid: Boolean;
    begin
      aKnown := True;
      if aKey.Match('sequenceStart') then
        Result := DoReadInt(aScan, vUpdate^.FirstId)
      else if aKey.Match('sequenceEnd') or aKey.Match('sequence') then
      begin
        Result := DoReadInt(aScan, vUpdate^.LastId);
        vSeen := True;
      end
      else if aKey.Match('time') or aKey.Match('timestamp') then
        Result := DoReadInt(aScan, vUpdate^.EventTime)
      else if aKey.Match('change') then
      begin
        Result := aScan.ReadText(vValue);
        vChange := vValue.ToString;
      end
      else if aKey.Match('changes') then
      begin
        Result := False;
        if not aScan.BeginObject then
          Exit;
        vInner := True;
        repeat
          case aScan.NextMember(vInner, vSide) of
            jssError:
              Exit;
            jssEnd:
              Break;
          end;
          vIsBid := vSide.Match('bids');
          if vIsBid then
          begin
            if not DoReadRows(aScan, aMarket, aLastId, vUpdate^.Bids,
              vUpdate^.BidCount, vUpdate^.StaleRows) then
              Exit;
          end
          else if vSide.Match('asks') then
          begin
            if not DoReadRows(aScan, aMarket, aLastId, vUpdate^.Asks,
              vUpdate^.AskCount, vUpdate^.StaleRows) then
              Exit;
          end
          else if not aScan.SkipValue then
            Exit;
        until False;
        Result := True;
      end
      else
      begin
        aKnown := False;
        Result := True;
      end;
    end);
  if not Result or not vSeen then
    Exit(False);
  aUpdate.EventTime := DoMs(aUpdate.EventTime);
  if aMarket.Futures then
    Result := DoParseFuturesChange(vChange, aMarket, aUpdate)
  else if aUpdate.FirstId <= 0 then
    Result := False;
end;

function sgcTraderKucoinWSParseMatch(const aText: string;
const aMarket: TsgcTraderKucoinMarket; out aTrade: TsgcTraderTrade): Boolean;
var
  vTrade: ^TsgcTraderTrade;
  vSize: string;
  vLots: Int64;
  vSide: string;
  vOK: Boolean;
begin
  aTrade := Default (TsgcTraderTrade);
  vTrade := @aTrade;
  vSize := '';
  vSide := '';
  vOK := True;
  Result := DoScanData(aText,
    function(var aScan: TsgcTraderJSONScan; const aKey: TsgcTraderJSONScanRange;
      out aKnown: Boolean): Boolean
    var
      vValue: TsgcTraderJSONScanRange;
    begin
      aKnown := True;
      if aKey.Match('price') then
        Result := aScan.ReadText(vValue) and vValue.TryToDecimal(vTrade^.Price)
      else if aKey.Match('size') then
      begin
        Result := aScan.ReadText(vValue);
        vSize := vValue.ToString;
      end
      else if aKey.Match('side') then
      begin
        Result := aScan.ReadText(vValue);
        vSide := vValue.ToString;
      end
      else if aKey.Match('tradeId') then
      begin
        Result := aScan.ReadText(vValue);
        vTrade^.TradeId := vValue.ToString;
      end
      else if aKey.Match('time') or aKey.Match('ts') then
        Result := DoReadInt(aScan, vTrade^.Time)
      else
      begin
        aKnown := False;
        Result := True;
      end;
    end);
  if not Result or not vOK then
    Exit(False);
  aTrade.Symbol := aMarket.Symbol;
  aTrade.Time := DoMs(aTrade.Time);
  if vSide = 'buy' then
    aTrade.Side := tsBuy
  else if vSide = 'sell' then
    aTrade.Side := tsSell
  else
    Exit(False);
  if aMarket.Futures then
  begin
    if not TryStrToInt64(vSize, vLots) then
      Exit(False);
    aTrade.Qty := aMarket.ContractsToBase(vLots);
  end
  else if not DoDec(vSize, aTrade.Qty) then
    Exit(False);
  Result := (aTrade.Price.Sign > 0) and (aTrade.Qty.Sign > 0) and
    (aTrade.TradeId <> '');
end;

function sgcTraderKucoinWSParseTicker(const aText: string;
const aMarket: TsgcTraderKucoinMarket; var aTicker: TsgcTraderTicker): Boolean;
var
  vTicker: TsgcTraderTicker;
  vPtr: ^TsgcTraderTicker;
  vTime: Int64;
  vPtrTime: ^Int64;
  vFactor: Double;
begin
  vTicker := aTicker;
  vPtr := @vTicker;
  vTime := 0;
  vPtrTime := @vTime;
  if aMarket.Futures then
    vFactor := aMarket.ContractSize.ToDouble
  else
    vFactor := 1;
  Result := DoScanData(aText,
    function(var aScan: TsgcTraderJSONScan; const aKey: TsgcTraderJSONScanRange;
      out aKnown: Boolean): Boolean
    var
      vValue: TsgcTraderJSONScanRange;
      vDouble: Double;
    begin
      aKnown := True;
      if aKey.Match('time') or aKey.Match('ts') then
        Exit(DoReadInt(aScan, vPtrTime^));
      if not(aKey.Match('bestAsk') or aKey.Match('bestAskPrice') or
        aKey.Match('bestBid') or aKey.Match('bestBidPrice') or
        aKey.Match('bestAskSize') or aKey.Match('bestBidSize') or
        aKey.Match('price')) then
      begin
        aKnown := False;
        Exit(True);
      end;
      Result := aScan.ReadText(vValue);
      if not Result then
        Exit;
      if vValue.Len = 0 then
        Exit;
      Result := vValue.TryToDouble(vDouble);
      if not Result then
        Exit;
      if aKey.Match('bestAsk') or aKey.Match('bestAskPrice') then
        vPtr^.Ask := vDouble
      else if aKey.Match('bestBid') or aKey.Match('bestBidPrice') then
        vPtr^.Bid := vDouble
      else if aKey.Match('bestAskSize') then
        vPtr^.AskQty := vDouble * vFactor
      else if aKey.Match('bestBidSize') then
        vPtr^.BidQty := vDouble * vFactor
      else
        vPtr^.Last := vDouble;
    end);
  if not Result then
    Exit;
  vTicker.Symbol := aMarket.Symbol;
  if vTime > 0 then
    vTicker.Time := DoMs(vTime);
  aTicker := vTicker;
end;

function sgcTraderKucoinWSParseCandle(const aText: string;
const aMarket: TsgcTraderKucoinMarket; aInterval: TsgcTraderInterval;
out aCandle: TsgcTraderCandle; out aTime: Int64): Boolean;
var
  vValues: TArray<string>;
  vPtr: ^TArray<string>;
  vTime: Int64;
  vPtrTime: ^Int64;
  vLots: Int64;
begin
  aCandle := Default (TsgcTraderCandle);
  aTime := 0;
  vValues := nil;
  vPtr := @vValues;
  vTime := 0;
  vPtrTime := @vTime;
  Result := DoScanData(aText,
    function(var aScan: TsgcTraderJSONScan; const aKey: TsgcTraderJSONScanRange;
      out aKnown: Boolean): Boolean
    var
      vValue: TsgcTraderJSONScanRange;
      vItem: Boolean;
    begin
      aKnown := True;
      if aKey.Match('time') then
        Exit(DoReadInt(aScan, vPtrTime^));
      if not aKey.Match('candles') then
      begin
        aKnown := False;
        Exit(True);
      end;
      Result := False;
      if not aScan.BeginArray then
        Exit;
      vItem := True;
      repeat
        case aScan.NextElement(vItem) of
          jssError:
            Exit;
          jssEnd:
            Break;
        end;
        if not aScan.ReadText(vValue) then
          Exit;
        vPtr^ := vPtr^ + [vValue.ToString];
      until False;
      Result := True;
    end);
  if not Result or (Length(vValues) < 7) then
    Exit(False);
  aTime := DoMs(vTime);
  aCandle.OpenTime := DoMs(StrToInt64Def(vValues[0], 0));
  aCandle.Open := DoFloat(vValues[1]);
  aCandle.Close := DoFloat(vValues[2]);
  aCandle.High := DoFloat(vValues[3]);
  aCandle.Low := DoFloat(vValues[4]);
  if aMarket.Futures then
  begin
    // ... the last item is the volume in contracts (the doc marks the sixth
    // ... one as wrong)
    if TryStrToInt64(vValues[6], vLots) then
      aCandle.Volume := aMarket.ContractsToBase(vLots).ToDouble
    else
      aCandle.Volume := DoFloat(vValues[6]) * aMarket.ContractSize.ToDouble;
  end
  else
    aCandle.Volume := DoFloat(vValues[5]);
  aCandle.Closed := (aTime > 0) and
    (aCandle.OpenTime + sgcTraderIntervalMs(aInterval) <= aTime);
  Result := aCandle.OpenTime > 0;
end;

function sgcTraderKucoinWSParseInstrument(const aText: string;
var aFunding: TsgcTraderFunding; out aTime: Int64): Boolean;
var
  vFunding: TsgcTraderFunding;
  vPtr: ^TsgcTraderFunding;
  vTime: Int64;
  vPtrTime: ^Int64;
begin
  vFunding := aFunding;
  vPtr := @vFunding;
  vTime := 0;
  vPtrTime := @vTime;
  Result := DoScanData(aText,
    function(var aScan: TsgcTraderJSONScan; const aKey: TsgcTraderJSONScanRange;
      out aKnown: Boolean): Boolean
    var
      vValue: TsgcTraderJSONScanRange;
      vDouble: Double;
    begin
      aKnown := True;
      if aKey.Match('timestamp') then
        Exit(DoReadInt(aScan, vPtrTime^));
      if not(aKey.Match('markPrice') or aKey.Match('indexPrice') or
        aKey.Match('fundingRate')) then
      begin
        aKnown := False;
        Exit(True);
      end;
      Result := aScan.ReadText(vValue) and vValue.TryToDouble(vDouble);
      if not Result then
        Exit;
      if aKey.Match('markPrice') then
        vPtr^.MarkPrice := vDouble
      else if aKey.Match('indexPrice') then
        vPtr^.IndexPrice := vDouble
      else
        vPtr^.Rate := vDouble;
    end);
  if not Result then
    Exit;
  aTime := DoMs(vTime);
  aFunding := vFunding;
end;

{ private half }

function sgcTraderKucoinFuturesAsset(const aCurrency: string): string;
begin
  Result := sgcTraderKucoinUnifiedAsset(aCurrency) +
    CS_SGCTRADER_FUTURES_BALANCE_SUFFIX;
end;

function DoSideOf(const S: string): TsgcTraderSide;
begin
  if SameText(S, 'sell') then
    Result := tsSell
  else
    Result := tsBuy;
end;

function DoLots(aObject: TJSONObject; const aName: string): Int64;
begin
  Result := StrToInt64Def(DoText(aObject, aName), 0);
end;

function DoBool(aObject: TJSONObject; const aName: string): Boolean;
begin
  Result := SameText(DoText(aObject, aName), 'true');
end;

function DoTif(const S: string; aPostOnly: Boolean): TsgcTraderTimeInForce;
begin
  if aPostOnly then
    Result := ttfPostOnly
  else if SameText(S, 'IOC') then
    Result := ttfIOC
  else if SameText(S, 'FOK') then
    Result := ttfFOK
  else
    Result := ttfGTC;
end;

{ the fields shared by the pushes and the REST rows of an order }
procedure DoReadOrder(aData: TJSONObject; aFutures: Boolean;
var aOrder: TsgcTraderKucoinOrder);
var
  vType, vStop: string;
begin
  aOrder.Order.Symbol := DoText(aData, 'symbol');
  aOrder.Order.ClientOrderId := DoText(aData, 'clientOid');
  aOrder.Order.ExchangeOrderId := DoText(aData, 'orderId');
  if aOrder.Order.ExchangeOrderId = '' then
    aOrder.Order.ExchangeOrderId := DoText(aData, 'id');
  // ... an order placed without a client id (web, app) keeps the order id
  if aOrder.Order.ClientOrderId = '' then
    aOrder.Order.ClientOrderId := aOrder.Order.ExchangeOrderId;
  aOrder.Order.Side := DoSideOf(DoText(aData, 'side'));
  vType := DoText(aData, 'orderType');
  if vType = '' then
    vType := DoText(aData, 'type');
  vStop := DoText(aData, 'stop');
  aOrder.Order.Price := DoDecOf(aData, 'price');
  aOrder.Order.StopPrice := DoDecOf(aData, 'stopPrice');
  if SameText(vType, 'market') then
  begin
    if vStop <> '' then
      aOrder.Order.OrderType := totStopMarket
    else
      aOrder.Order.OrderType := totMarket;
  end
  else if vStop <> '' then
    aOrder.Order.OrderType := totStopLimit
  else
    aOrder.Order.OrderType := totLimit;
  aOrder.Order.TimeInForce := DoTif(DoText(aData, 'timeInForce'),
    DoBool(aData, 'postOnly'));
  aOrder.Order.ReduceOnly := DoBool(aData, 'reduceOnly') or
    DoBool(aData, 'closeOrder');
  aOrder.MarginMode := DoText(aData, 'marginMode');
end;

{ the status of a filled or canceled order whose done row says which }
function DoFinal(aFilledAll: Boolean): TsgcTraderOrderStatus;
begin
  if aFilledAll then
    Result := tosFilled
  else
    Result := tosCanceled;
end;

function DoOpenStatus(aFilled: Boolean): TsgcTraderOrderStatus;
begin
  if aFilled then
    Result := tosPartiallyFilled
  else
    Result := tosNew;
end;

function DoPushData(const aText: string; out aRoot: TJSONValue;
out aData: TJSONObject): Boolean;
begin
  aData := nil;
  aRoot := TJSONObject.ParseJSONValue(aText);
  Result := (aRoot is TJSONObject) and
    (TJSONObject(aRoot).GetValue('data') is TJSONObject);
  if Result then
    aData := TJSONObject(TJSONObject(aRoot).GetValue('data'));
end;

function sgcTraderKucoinWSParseOrder(const aText: string;
out aOrder: TsgcTraderKucoinOrder): Boolean;
var
  vRoot: TJSONValue;
  vData: TJSONObject;
  vType, vTopic: string;
  vFutures, vFilled, vRemain0: Boolean;
  vSize: string;
begin
  aOrder := Default (TsgcTraderKucoinOrder);
  Result := DoPushData(aText, vRoot, vData);
  try
    if not Result then
      Exit;
    vTopic := DoText(TJSONObject(vRoot), 'topic');
    vFutures := vTopic.StartsWith('/contract');
    DoReadOrder(vData, vFutures, aOrder);
    vType := DoText(vData, 'type');
    vSize := DoText(vData, 'size');
    if vSize = '' then
      vSize := DoText(vData, 'originSize');
    if vFutures then
    begin
      aOrder.Lots := StrToInt64Def(vSize, 0);
      aOrder.FilledLots := DoLots(vData, 'filledSize');
      vFilled := aOrder.FilledLots > 0;
    end
    else
    begin
      DoDec(vSize, aOrder.Order.Qty);
      aOrder.Order.FilledQty := DoDecOf(vData, 'filledSize');
      vFilled := aOrder.Order.FilledQty.Sign > 0;
    end;
    vRemain0 := (DoText(vData, 'remainSize') <> '') and
      (DoDecOf(vData, 'remainSize').Sign = 0);
    aOrder.Order.UpdateTime := DoMs(StrToInt64Def(DoText(vData, 'ts'), 0));
    aOrder.Order.CreateTime :=
      DoMs(StrToInt64Def(DoText(vData, 'orderTime'), 0));
    if vType = 'filled' then
      aOrder.Order.Status := tosFilled
    else if vType = 'canceled' then
      aOrder.Order.Status := tosCanceled
    else if vType = 'match' then
    begin
      if vRemain0 then
        aOrder.Order.Status := tosFilled
      else
        aOrder.Order.Status := tosPartiallyFilled;
      aOrder.IsMatch := True;
      aOrder.Fill.TradeId := DoText(vData, 'tradeId');
      aOrder.Fill.ExchangeOrderId := aOrder.Order.ExchangeOrderId;
      aOrder.Fill.ClientOrderId := aOrder.Order.ClientOrderId;
      aOrder.Fill.Symbol := aOrder.Order.Symbol;
      aOrder.Fill.Side := aOrder.Order.Side;
      aOrder.Fill.Price := DoDecOf(vData, 'matchPrice');
      if vFutures then
        aOrder.MatchLots := DoLots(vData, 'matchSize')
      else
        aOrder.Fill.Qty := DoDecOf(vData, 'matchSize');
      aOrder.Fill.IsMaker := SameText(DoText(vData, 'liquidity'), 'maker');
      aOrder.Fill.Time := aOrder.Order.UpdateTime;
    end
    else
      // ... received, open, update (a size change)
      aOrder.Order.Status := DoOpenStatus(vFilled);
    Result := aOrder.Order.Symbol <> '';
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKucoinWSParseBalance(const aText: string;
out aBalance: TsgcTraderBalance): Boolean;
var
  vRoot: TJSONValue;
  vData: TJSONObject;
begin
  aBalance := Default (TsgcTraderBalance);
  Result := DoPushData(aText, vRoot, vData);
  try
    if not Result then
      Exit;
    aBalance.Asset := sgcTraderKucoinUnifiedAsset(DoText(vData, 'currency'));
    aBalance.Free := DoDecOf(vData, 'available');
    aBalance.Locked := DoDecOf(vData, 'hold');
    Result := aBalance.Asset <> '';
  finally
    vRoot.Free;
  end;
end;

function DoFuturesBalance(aData: TJSONObject; const aEquity: string)
  : TsgcTraderBalance;
begin
  Result.Asset := sgcTraderKucoinFuturesAsset(DoText(aData, 'currency'));
  Result.Free := DoDecOf(aData, 'availableBalance');
  Result.Locked := DoDecOf(aData, aEquity) - Result.Free;
end;

function sgcTraderKucoinWSParseWallet(const aText: string;
out aBalance: TsgcTraderBalance): Boolean;
var
  vRoot: TJSONValue;
  vData: TJSONObject;
begin
  aBalance := Default (TsgcTraderBalance);
  Result := DoPushData(aText, vRoot, vData);
  try
    // ... the other subjects of the topic are deprecated
    Result := Result and (DoText(TJSONObject(vRoot), 'subject')
      = 'walletBalance.change');
    if Result then
      aBalance := DoFuturesBalance(vData, 'equity');
  finally
    vRoot.Free;
  end;
end;

procedure DoReadPosition(aData: TJSONObject;
out aPosition: TsgcTraderKucoinPosition);
var
  vLeverage: string;
begin
  aPosition := Default (TsgcTraderKucoinPosition);
  aPosition.Position.Symbol := DoText(aData, 'symbol');
  aPosition.Contracts := DoLots(aData, 'currentQty');
  aPosition.Position.EntryPrice := DoDecOf(aData, 'avgEntryPrice');
  aPosition.Position.MarkPrice := DoDecOf(aData, 'markPrice');
  aPosition.Position.LiquidationPrice := DoDecOf(aData, 'liquidationPrice');
  aPosition.Position.UnrealizedPnL := DoFloat(DoText(aData, 'unrealisedPnl'));
  aPosition.Position.Margin := DoFloat(DoText(aData, 'posMargin'));
  vLeverage := DoText(aData, 'leverage');
  if vLeverage = '' then
    vLeverage := DoText(aData, 'realLeverage');
  aPosition.Position.Leverage := Round(DoFloat(vLeverage));
  if SameText(DoText(aData, 'marginMode'), 'CROSS') or DoBool(aData, 'crossMode')
  then
    aPosition.Position.MarginMode := tmmCross
  else
    aPosition.Position.MarginMode := tmmIsolated;
  aPosition.PositionSide := DoText(aData, 'positionSide');
  aPosition.Position.UpdateTime :=
    DoMs(StrToInt64Def(DoText(aData, 'currentTimestamp'), 0));
end;

function sgcTraderKucoinWSParsePosition(const aText: string;
out aPosition: TsgcTraderKucoinPosition): Boolean;
var
  vRoot: TJSONValue;
  vData: TJSONObject;
begin
  aPosition := Default (TsgcTraderKucoinPosition);
  Result := DoPushData(aText, vRoot, vData);
  try
    Result := Result and (DoText(TJSONObject(vRoot), 'subject')
      = 'position.change') and (DoText(vData, 'currentQty') <> '');
    if Result then
      DoReadPosition(vData, aPosition);
  finally
    vRoot.Free;
  end;
end;

{ a REST order row: spot HF (active, cancelExist, size, dealSize) or futures
  (isActive, status, size and filledSize in lots) }
procedure DoReadRestOrder(aRow: TJSONObject; aFutures: Boolean;
out aOrder: TsgcTraderKucoinOrder);
var
  vActive: Boolean;
  vFilled, vAll: Boolean;
begin
  aOrder := Default (TsgcTraderKucoinOrder);
  DoReadOrder(aRow, aFutures, aOrder);
  if aFutures then
  begin
    aOrder.Lots := DoLots(aRow, 'size');
    aOrder.FilledLots := DoLots(aRow, 'filledSize');
    if aOrder.FilledLots = 0 then
      aOrder.FilledLots := DoLots(aRow, 'dealSize');
    vActive := DoBool(aRow, 'isActive');
    vFilled := aOrder.FilledLots > 0;
    vAll := vFilled and (aOrder.FilledLots >= aOrder.Lots);
  end
  else
  begin
    aOrder.Order.Qty := DoDecOf(aRow, 'size');
    aOrder.Order.FilledQty := DoDecOf(aRow, 'dealSize');
    vActive := DoBool(aRow, 'active');
    vFilled := aOrder.Order.FilledQty.Sign > 0;
    vAll := vFilled and (aOrder.Order.FilledQty >= aOrder.Order.Qty);
  end;
  aOrder.Order.CreateTime := DoMs(StrToInt64Def(DoText(aRow, 'createdAt'), 0));
  aOrder.Order.UpdateTime :=
    DoMs(StrToInt64Def(DoText(aRow, 'lastUpdatedAt'), 0));
  if aOrder.Order.UpdateTime = 0 then
    aOrder.Order.UpdateTime :=
      DoMs(StrToInt64Def(DoText(aRow, 'updatedAt'), 0));
  if vActive then
    aOrder.Order.Status := DoOpenStatus(vFilled)
  else
    // ... a market order by funds has size 0: a deal size is a fill
    aOrder.Order.Status :=
      DoFinal(vAll or (vFilled and not aFutures and aOrder.Order.Qty.IsZero));
end;

function DoDataList(aRoot: TJSONValue): TJSONArray;
var
  vData: TJSONValue;
begin
  Result := nil;
  vData := TJSONObject(aRoot).GetValue('data');
  if vData is TJSONArray then
    Result := TJSONArray(vData)
  else if (vData is TJSONObject) and
    (TJSONObject(vData).GetValue('items') is TJSONArray) then
    Result := TJSONArray(TJSONObject(vData).GetValue('items'));
end;

function sgcTraderKucoinParseOrders(const aBody: string; aFutures: Boolean)
  : TArray<TsgcTraderKucoinOrder>;
var
  vRoot: TJSONValue;
  vList: TJSONArray;
  vOrder: TsgcTraderKucoinOrder;
  i: Integer;
begin
  Result := nil;
  vRoot := DoEnvelope(aBody);
  try
    vList := DoDataList(vRoot);
    if vList <> nil then
      for i := 0 to vList.Count - 1 do
        if vList.Items[i] is TJSONObject then
        begin
          DoReadRestOrder(TJSONObject(vList.Items[i]), aFutures, vOrder);
          if vOrder.Order.Symbol <> '' then
            Result := Result + [vOrder];
        end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKucoinParseOrder(const aBody: string; aFutures: Boolean;
out aOrder: TsgcTraderKucoinOrder): Boolean;
var
  vRoot, vData: TJSONValue;
begin
  aOrder := Default (TsgcTraderKucoinOrder);
  vRoot := DoEnvelope(aBody);
  try
    vData := TJSONObject(vRoot).GetValue('data');
    Result := vData is TJSONObject;
    if Result then
    begin
      DoReadRestOrder(TJSONObject(vData), aFutures, aOrder);
      Result := aOrder.Order.Symbol <> '';
    end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKucoinParseActiveSymbols(const aBody: string): TArray<string>;
var
  vRoot, vData, vList: TJSONValue;
  i: Integer;
begin
  Result := nil;
  vRoot := DoEnvelope(aBody);
  try
    vData := TJSONObject(vRoot).GetValue('data');
    if vData is TJSONObject then
    begin
      vList := TJSONObject(vData).GetValue('symbols');
      if vList is TJSONArray then
        for i := 0 to TJSONArray(vList).Count - 1 do
          Result := Result + [DoValueText(TJSONArray(vList).Items[i])];
    end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKucoinParseFills(const aBody: string; aFutures: Boolean)
  : TArray<TsgcTraderKucoinOrder>;
var
  vRoot: TJSONValue;
  vList: TJSONArray;
  vRow: TJSONObject;
  vFill: TsgcTraderKucoinOrder;
  vTime: Int64;
  i: Integer;
begin
  Result := nil;
  vRoot := DoEnvelope(aBody);
  try
    vList := DoDataList(vRoot);
    if vList <> nil then
      for i := 0 to vList.Count - 1 do
      begin
        if not(vList.Items[i] is TJSONObject) then
          Continue;
        vRow := TJSONObject(vList.Items[i]);
        vFill := Default (TsgcTraderKucoinOrder);
        vFill.IsMatch := True;
        vFill.Fill.TradeId := DoText(vRow, 'tradeId');
        vFill.Fill.ExchangeOrderId := DoText(vRow, 'orderId');
        vFill.Fill.Symbol := DoText(vRow, 'symbol');
        vFill.Fill.Side := DoSideOf(DoText(vRow, 'side'));
        vFill.Fill.Price := DoDecOf(vRow, 'price');
        if aFutures then
          vFill.MatchLots := DoLots(vRow, 'size')
        else
          vFill.Fill.Qty := DoDecOf(vRow, 'size');
        vFill.Fill.Fee := DoDecOf(vRow, 'fee');
        vFill.Fill.FeeAsset := sgcTraderKucoinUnifiedAsset
          (DoText(vRow, 'feeCurrency'));
        vFill.Fill.IsMaker := SameText(DoText(vRow, 'liquidity'), 'maker');
        vTime := StrToInt64Def(DoText(vRow, 'tradeTime'), 0);
        if vTime = 0 then
          vTime := StrToInt64Def(DoText(vRow, 'createdAt'), 0);
        vFill.Fill.Time := DoMs(vTime);
        if vFill.Fill.TradeId <> '' then
          Result := Result + [vFill];
      end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKucoinParseFillsNext(const aBody: string; aFutures: Boolean;
aCount, aLimit: Integer): string;
var
  vRoot, vData: TJSONValue;
  vPage, vTotal: Integer;
begin
  Result := '';
  vRoot := DoEnvelope(aBody);
  try
    vData := TJSONObject(vRoot).GetValue('data');
    if not(vData is TJSONObject) then
      Exit;
    if aFutures then
    begin
      vPage := StrToIntDef(DoText(TJSONObject(vData), 'currentPage'), 0);
      vTotal := StrToIntDef(DoText(TJSONObject(vData), 'totalPage'), 0);
      if (vPage > 0) and (vPage < vTotal) then
        Result := IntToStr(vPage + 1);
    end
    else if aCount >= aLimit then
    begin
      Result := DoText(TJSONObject(vData), 'lastId');
      if Result = '0' then
        Result := '';
    end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKucoinParseAccounts(const aBody: string)
  : TArray<TsgcTraderBalance>;
var
  vRoot: TJSONValue;
  vList: TJSONArray;
  vRow: TJSONObject;
  vBalance: TsgcTraderBalance;
  i: Integer;
begin
  Result := nil;
  vRoot := DoEnvelope(aBody);
  try
    vList := DoDataList(vRoot);
    if vList <> nil then
      for i := 0 to vList.Count - 1 do
        if vList.Items[i] is TJSONObject then
        begin
          vRow := TJSONObject(vList.Items[i]);
          // ... only the trade account holds the spot balances
          if not SameText(DoText(vRow, 'type'), 'trade') then
            Continue;
          vBalance.Asset := sgcTraderKucoinUnifiedAsset
            (DoText(vRow, 'currency'));
          vBalance.Free := DoDecOf(vRow, 'available');
          vBalance.Locked := DoDecOf(vRow, 'holds');
          if vBalance.Asset <> '' then
            Result := Result + [vBalance];
        end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKucoinParseAccountOverview(const aBody: string)
  : TsgcTraderBalance;
var
  vRoot, vData: TJSONValue;
begin
  Result := Default (TsgcTraderBalance);
  vRoot := DoEnvelope(aBody);
  try
    vData := TJSONObject(vRoot).GetValue('data');
    if vData is TJSONObject then
      Result := DoFuturesBalance(TJSONObject(vData), 'accountEquity');
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKucoinParsePositions(const aBody: string)
  : TArray<TsgcTraderKucoinPosition>;
var
  vRoot: TJSONValue;
  vList: TJSONArray;
  vPosition: TsgcTraderKucoinPosition;
  i: Integer;
begin
  Result := nil;
  vRoot := DoEnvelope(aBody);
  try
    vList := DoDataList(vRoot);
    if vList <> nil then
      for i := 0 to vList.Count - 1 do
        if vList.Items[i] is TJSONObject then
        begin
          DoReadPosition(TJSONObject(vList.Items[i]), vPosition);
          if vPosition.Position.Symbol <> '' then
            Result := Result + [vPosition];
        end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKucoinParsePositionMode(const aBody: string): Boolean;
var
  vRoot, vData: TJSONValue;
begin
  Result := False;
  vRoot := DoEnvelope(aBody);
  try
    vData := TJSONObject(vRoot).GetValue('data');
    if vData is TJSONObject then
      Result := DoText(TJSONObject(vData), 'positionMode') = '1';
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKucoinParseOrderAck(const aBody: string;
out aOrderId, aClientOid: string): Boolean;
var
  vRoot, vData: TJSONValue;
begin
  aOrderId := '';
  aClientOid := '';
  vRoot := DoEnvelope(aBody);
  try
    vData := TJSONObject(vRoot).GetValue('data');
    if vData is TJSONObject then
    begin
      aOrderId := DoText(TJSONObject(vData), 'newOrderId');
      if aOrderId = '' then
        aOrderId := DoText(TJSONObject(vData), 'orderId');
      aClientOid := DoText(TJSONObject(vData), 'clientOid');
    end;
    Result := aOrderId <> '';
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKucoinParseFees(const aBody: string)
  : TArray<TsgcTraderKucoinFee>;
var
  vRoot: TJSONValue;
  vList: TJSONArray;
  vRow: TJSONObject;
  vFee: TsgcTraderKucoinFee;
  i: Integer;
begin
  Result := nil;
  vRoot := DoEnvelope(aBody);
  try
    vList := DoDataList(vRoot);
    if vList <> nil then
      for i := 0 to vList.Count - 1 do
        if vList.Items[i] is TJSONObject then
        begin
          vRow := TJSONObject(vList.Items[i]);
          vFee.NativeSymbol := DoText(vRow, 'symbol');
          if (vFee.NativeSymbol <> '') and DoDec(DoText(vRow, 'makerFeeRate'),
            vFee.Maker) and DoDec(DoText(vRow, 'takerFeeRate'), vFee.Taker) then
            Result := Result + [vFee];
        end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKucoinIsUnknownOrder(const aCode, aMsg: string): Boolean;
var
  vMsg: string;
begin
  // ... https://www.kucoin.com/docs-new/error-code/futures.md: 100004 is
  // ... an order in a not cancelable state; there and in
  // ... https://www.kucoin.com/docs-new/error-code/spot.md 400100 is a
  // ... parameter error, so it needs the order text
  vMsg := LowerCase(aMsg);
  Result := (aCode = '100004') or (Pos('not exist', vMsg) > 0) or
    (Pos('cannot be cancel', vMsg) > 0) or (Pos('not allow', vMsg) > 0);
end;

function DoJsonText(const S: string): string;
begin
  // ... client ids, symbols and decimals hold no quote or backslash
  Result := '"' + S + '"';
end;

function DoTifText(const aOrder: TsgcTraderOrder): string;
begin
  case aOrder.TimeInForce of
    ttfIOC:
      Result := 'IOC';
    ttfFOK:
      Result := 'FOK';
  else
    Result := 'GTC';
  end;
end;

function DoSideText(const aOrder: TsgcTraderOrder): string;
begin
  if aOrder.Side = tsSell then
    Result := 'sell'
  else
    Result := 'buy';
end;

function sgcTraderKucoinSpotOrderBody(const aOrder: TsgcTraderOrder;
const aNativeSymbol: string): string;
begin
  if aOrder.OrderType in [totStopMarket, totStopLimit, totTakeProfitMarket,
    totTakeProfitLimit] then
    raise EsgcTraderKucoin.Create
      ('KuCoin spot stop orders are not supported (they use the stop order ' +
      'endpoint)');
  if aOrder.ReduceOnly then
    raise EsgcTraderKucoin.Create('KuCoin spot orders have no reduce only');
  if aOrder.Qty.Sign <= 0 then
    raise EsgcTraderKucoin.Create('KuCoin: the order has no quantity');
  Result := '{"clientOid":' + DoJsonText(aOrder.ClientOrderId) + ',"side":' +
    DoJsonText(DoSideText(aOrder)) + ',"symbol":' + DoJsonText(aNativeSymbol);
  if aOrder.OrderType = totMarket then
    Result := Result + ',"type":"market","size":' +
      DoJsonText(aOrder.Qty.ToString)
  else
  begin
    Result := Result + ',"type":"limit","price":' +
      DoJsonText(aOrder.Price.ToString) + ',"size":' +
      DoJsonText(aOrder.Qty.ToString) + ',"timeInForce":' +
      DoJsonText(DoTifText(aOrder));
    if aOrder.TimeInForce = ttfPostOnly then
      Result := Result + ',"postOnly":true';
  end;
  Result := Result + '}';
end;

function sgcTraderKucoinFuturesOrderBody(const aOrder: TsgcTraderOrder;
const aNativeSymbol: string; aLots: Int64; const aMarginMode: string;
aLeverage: Integer): string;
var
  vStop: string;
  vUp: Boolean;
begin
  if aLots <= 0 then
    raise EsgcTraderKucoin.Create('KuCoin: the order has no contracts');
  Result := '{"clientOid":' + DoJsonText(aOrder.ClientOrderId) + ',"side":' +
    DoJsonText(DoSideText(aOrder)) + ',"symbol":' + DoJsonText(aNativeSymbol) +
    ',"size":' + IntToStr(aLots);
  if aOrder.OrderType in [totMarket, totStopMarket, totTakeProfitMarket] then
    Result := Result + ',"type":"market"'
  else
  begin
    Result := Result + ',"type":"limit","price":' +
      DoJsonText(aOrder.Price.ToString) + ',"timeInForce":' +
      DoJsonText(DoTifText(aOrder));
    if aOrder.TimeInForce = ttfPostOnly then
      Result := Result + ',"postOnly":true';
  end;
  if aOrder.OrderType in [totStopMarket, totStopLimit, totTakeProfitMarket,
    totTakeProfitLimit] then
  begin
    if aOrder.StopPrice.Sign <= 0 then
      raise EsgcTraderKucoin.Create('KuCoin: the stop order has no stop price');
    // ... a stop buys above and sells below the market; a take profit the
    // ... other way round; TP is the last trade price
    vUp := (aOrder.Side = tsBuy) = (aOrder.OrderType in [totStopMarket,
      totStopLimit]);
    if vUp then
      vStop := 'up'
    else
      vStop := 'down';
    Result := Result + ',"stop":' + DoJsonText(vStop) + ',"stopPriceType":"TP"'
      + ',"stopPrice":' + DoJsonText(aOrder.StopPrice.ToString);
  end;
  if aOrder.ReduceOnly then
    Result := Result + ',"reduceOnly":true';
  if aMarginMode <> '' then
    Result := Result + ',"marginMode":' + DoJsonText(aMarginMode);
  if aLeverage > 0 then
    Result := Result + ',"leverage":' + IntToStr(aLeverage);
  Result := Result + '}';
end;

end.
