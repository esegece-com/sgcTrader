{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Gate_Parse;

{$I sgcVer.inc}
{ Gate spot and USDT settled perpetual parse and normalize functions, public
  half (APIv4 REST and the WebSocket v4 market data). No network, no VCL.

  Sources, fetched 2026-11-26 (research) and checked live 2026-11-27:
  - REST: https://www.gate.com/docs/developers/apiv4/en/ and the official
  SDK models CurrencyPair.md and Contract.md
  (https://github.com/gateio/gateapi-python/tree/master/docs).
  - Spot WS: https://www.gate.com/docs/developers/apiv4/ws/en/ (spot.obu,
  spot.trades, spot.tickers, spot.candlesticks).
  - Futures WS: https://www.gate.com/docs/developers/futures/ws/en/
  (futures.obu, futures.trades, futures.tickers, futures.candlesticks).

  Symbols. Spot BTC_USDT is BTC/USDT, the USDT settled perpetual BTC_USDT is
  BTC/USDT:USDT: the venue uses the same string for both, so every lookup is
  keyed by the market too. Inverse, pre-market and non USDT contracts are
  skipped and counted.

  Quantities. Futures sizes are contracts; one contract is quanto_multiplier
  base units. The registry instrument holds base units: ContractSize =
  quanto_multiplier, LotStep = contract step x quanto_multiplier, MinQty =
  order_size_min x quanto_multiplier, so the book lots (QtyLots) are the same
  number on the contract grid and on the base grid. The contract step is 1,
  or the precision of order_size_min when enable_decimal is true (the venue
  publishes no step field). Sizes arrive as strings or numbers: futures.obu
  always sends strings, futures.trades and the REST answers send strings
  only with the header X-Gate-Size-Decimal: 1 (checked live 2026-11-27);
  both forms are read exactly, never through a float.

  Order book V2 (obu). full = true is a snapshot (it can come more than once)
  and sets the book id to u; an update is continuous when U = book id + 1,
  otherwise the stream is discontinuous and the client subscribes again (the
  bspGate rule of sgcTrader_OrderBook). An update without levels still
  advances the id. Levels are [price, size] string pairs, size 0 removes the
  level. }

interface

uses
  System.SysUtils, System.Classes, System.JSON, System.Generics.Collections,
  // sgc
  sgcTrader_Decimal, sgcTrader_Types, sgcTrader_JSONScan, sgcTrader_OrderBook,
  sgcTrader_Candles;

const
  { candlesticks per REST request: spot 1000, futures 2000 }
  CS_SGCTRADER_GATE_SPOT_CANDLES_MAX = 1000;
  CS_SGCTRADER_GATE_FUTURES_CANDLES_MAX = 2000;

type
  { a REST answer that is a Gate error object (label, message) }
  EsgcTraderGateVenue = class(Exception);

  { what the adapter keeps per market }
  TsgcTraderGateMarket = record
    Symbol: string;
    Native: string;
    Futures: Boolean;
    PriceStep: TsgcTraderDecimal;
    { venue size step: base units on spot, contracts on futures }
    QtyStep: TsgcTraderDecimal;
    { base units of one lot: the instrument LotStep }
    BaseLot: TsgcTraderDecimal;
    { base units per contract, 1 on spot }
    Multiplier: Double;
    PriceGrid: TsgcTraderJSONScanGrid;
    QtyGrid: TsgcTraderJSONScanGrid;
    function Init(const aInstrument: TsgcTraderInstrument;
      const aQtyStep: TsgcTraderDecimal): Boolean;
  end;

  TsgcTraderGateInstrument = record
    Instrument: TsgcTraderInstrument;
    { venue size step (see TsgcTraderGateMarket.QtyStep) }
    QtyStep: TsgcTraderDecimal;
  end;

  TsgcTraderGateInstruments = record
    Items: TArray<TsgcTraderGateInstrument>;
    Skipped: Integer;
  end;

  TsgcTraderGateChannel = (gchNone, gchBook, gchTrades, gchTicker, gchCandles,
    gchPong, gchOther);

  { top level of one WS message: Event is subscribe, unsubscribe or update;
    Native and Interval come from the result (contract, currency_pair, the
    obu stream name or the candle name) }
  TsgcTraderGateRoute = record
    Channel: TsgcTraderGateChannel;
    ChannelName: string;
    Event: string;
    Native: string;
    Interval: string;
    Status: string;
    Error: string;
    TimeMs: Int64;
  end;

  { one obu message; the arrays grow and are reused }
  TsgcTraderGateBookUpdate = record
    Bids: TArray<TsgcTraderBookLevel>;
    Asks: TArray<TsgcTraderBookLevel>;
    BidCount: Integer;
    AskCount: Integer;
    Full: Boolean;
    FirstId: Int64;
    LastId: Int64;
    Time: Int64;
    procedure Init(aCapacity: Integer);
    { the sequence info of the bspGate rule, aDepth: subscribed level }
    function SeqInfo(aDepth: Integer): TsgcTraderBookSeqInfo;
  end;

  { the candle interval as Gate names it, '' when the market has none }
function sgcTraderGateIntervalText(aInterval: TsgcTraderInterval;
  aFutures: Boolean): string;
function sgcTraderGateTryTextToInterval(const aText: string;
  out aInterval: TsgcTraderInterval): Boolean;
{ a.b exactly, trailing zeros removed }
function sgcTraderGateMulDecimal(const A, B: TsgcTraderDecimal)
  : TsgcTraderDecimal;
{ REST: 'label: message' of an error object, '' for any other body }
function sgcTraderGateRestError(const aBody: string): string;
{ REST /spot/currency_pairs; raises EsgcTraderGateVenue }
function sgcTraderGateParseSpotPairs(const aBody, aBrokerId: string)
  : TsgcTraderGateInstruments;
{ REST /futures/usdt/contracts; raises EsgcTraderGateVenue }
function sgcTraderGateParseContracts(const aBody, aBrokerId: string)
  : TsgcTraderGateInstruments;
{ REST /spot/time: server_time in ms; raises EsgcTraderGateVenue }
function sgcTraderGateParseServerTime(const aBody: string): Int64;
{ REST /spot/candlesticks rows (t, quote volume, close, high, low, open, base
  volume, window closed), oldest first; raises EsgcTraderGateVenue }
function sgcTraderGateParseSpotCandles(const aBody: string)
  : TArray<TsgcTraderCandle>;
{ REST /futures/usdt/candlesticks objects (t, v contracts, c, h, l, o, sum),
  oldest first; Volume in base units; a bar is closed when it ended at or
  before aNowMs; raises EsgcTraderGateVenue }
function sgcTraderGateParseFuturesCandles(const aBody: string;
  aMultiplier: Double; aIntervalMs, aNowMs: Int64): TArray<TsgcTraderCandle>;
function sgcTraderGateRoute(const aRaw: string;
  out aRoute: TsgcTraderGateRoute): Boolean;
{ spot.obu or futures.obu update of aMarket }
function sgcTraderGateParseBook(const aRaw: string;
  const aMarket: TsgcTraderGateMarket;
  var aBook: TsgcTraderGateBookUpdate): Boolean;
{ spot.trades (one trade) or futures.trades (an array, size signed: a
  negative size is a sell) }
function sgcTraderGateParseTrades(const aRaw: string;
  const aMarket: TsgcTraderGateMarket;
  out aTrades: TArray<TsgcTraderTrade>): Boolean;
{ spot.tickers or futures.tickers; fields that are absent are kept. On
  futures aHasFunding is True and aFunding holds funding_rate,
  funding_next_apply, mark_price and index_price }
function sgcTraderGateParseTicker(const aRaw: string;
  const aMarket: TsgcTraderGateMarket; var aTicker: TsgcTraderTicker;
  var aFunding: TsgcTraderFunding; out aHasFunding: Boolean): Boolean;
{ spot.candlesticks (one bar) or futures.candlesticks (an array); Volume in
  base units }
function sgcTraderGateParseCandles(const aRaw: string;
  const aMarket: TsgcTraderGateMarket; out aInterval: TsgcTraderInterval;
  out aCandles: TArray<TsgcTraderCandle>): Boolean;

const
  { the client order id travels in the order text: the prefix t- and at
    most 28 characters of 0-9 A-Z a-z _ - . (Gate APIv4, Order.text) }
  CS_SGCTRADER_GATE_TEXT_PREFIX = 't-';
  CS_SGCTRADER_GATE_TEXT_MAX = 28;
  { the settle currency of the USDT perpetuals: futures fees and balance }
  CS_SGCTRADER_GATE_SETTLE_ASSET = 'USDT';

type
  { an order of a private push or of a REST answer in venue units: base on
    spot, contracts on futures (absolute, the side carries the sign) }
  TsgcTraderGateOrderRow = record
    Native: string;
    OrderId: string;
    Text: string;
    Side: TsgcTraderSide;
    OrderType: string;
    Tif: string;
    Price: TsgcTraderDecimal;
    Amount: TsgcTraderDecimal;
    Left: TsgcTraderDecimal;
    Filled: TsgcTraderDecimal;
    AvgPrice: TsgcTraderDecimal;
    ReduceOnly: Boolean;
    Status: string;
    FinishAs: string;
    Event: string;
    CreateMs: Int64;
    UpdateMs: Int64;
  end;

  { a fill of spot.usertrades, futures.usertrades or my_trades }
  TsgcTraderGateFillRow = record
    Native: string;
    TradeId: string;
    OrderId: string;
    Text: string;
    Side: TsgcTraderSide;
    Price: TsgcTraderDecimal;
    Amount: TsgcTraderDecimal;
    Fee: TsgcTraderDecimal;
    FeeCurrency: string;
    Maker: Boolean;
    TimeMs: Int64;
  end;

  { a futures position (REST Position), size in signed contracts }
  TsgcTraderGatePositionRow = record
    Native: string;
    Size: TsgcTraderDecimal;
    EntryPrice: TsgcTraderDecimal;
    MarkPrice: TsgcTraderDecimal;
    LiquidationPrice: TsgcTraderDecimal;
    UnrealizedPnL: Double;
    Margin: Double;
    { 0 is cross margin (CrossLimit holds the leverage), above 0 isolated }
    Leverage: Integer;
    CrossLimit: Integer;
    Mode: string;
    UpdateMs: Int64;
  end;

  TsgcTraderGateFuturesAccount = record
    Balance: TsgcTraderBalance;
    DualMode: Boolean;
  end;

  { the Gate text of a client order id, '' when the id breaks the text rules }
function sgcTraderGateClientText(const aClientOrderId: string): string;
{ the client order id of a Gate text, '' when the text has no t- prefix }
function sgcTraderGateClientIdOf(const aText: string): string;
{ label of a REST error answer (label, message), '' when there is none }
function sgcTraderGateErrorLabel(const aBody: string): string;
{ the labels of an order that is unknown or already final }
function sgcTraderGateIsUnknownOrder(const aLabel: string): Boolean;
{ gtc, ioc, fok or poc; a market order is ioc }
function sgcTraderGateTifText(const aOrder: TsgcTraderOrder): string;
{ unified base quantity to the venue size (contracts on futures); False
  when it is not a whole number of lots }
function sgcTraderGateContracts(const aQty: TsgcTraderDecimal;
  const aMarket: TsgcTraderGateMarket;
  out aContracts: TsgcTraderDecimal): Boolean;
{ venue size (contracts on futures) to the unified base quantity }
function sgcTraderGateBaseQty(const aSize: TsgcTraderDecimal;
  const aMarket: TsgcTraderGateMarket): TsgcTraderDecimal;
{ spot.orders, futures.orders, a REST order or a REST order list
  (spot open_orders nests the orders per pair) }
function sgcTraderGateParseOrders(const aRaw: string; aFutures: Boolean)
  : TArray<TsgcTraderGateOrderRow>;
{ spot.usertrades, futures.usertrades or a REST my_trades list }
function sgcTraderGateParseFills(const aRaw: string; aFutures: Boolean)
  : TArray<TsgcTraderGateFillRow>;
{ REST futures positions (list or one position) }
function sgcTraderGateParsePositions(const aRaw: string)
  : TArray<TsgcTraderGatePositionRow>;
{ spot.balances push or REST spot accounts }
function sgcTraderGateParseSpotBalances(const aRaw: string)
  : TArray<TsgcTraderBalance>;
{ REST futures account: the settle balance and the dual mode flag }
function sgcTraderGateParseFuturesAccount(const aBody: string)
  : TsgcTraderGateFuturesAccount;
{ REST account detail: user_id (the futures private channels need it) }
function sgcTraderGateParseUserId(const aBody: string): string;
function sgcTraderGateMapOrder(const aRow: TsgcTraderGateOrderRow;
  const aMarket: TsgcTraderGateMarket; out aOrder: TsgcTraderOrder): Boolean;
function sgcTraderGateMapFill(const aRow: TsgcTraderGateFillRow;
  const aMarket: TsgcTraderGateMarket; out aFill: TsgcTraderFill): Boolean;
{ False for a dual mode (hedge) position }
function sgcTraderGateMapPosition(const aRow: TsgcTraderGatePositionRow;
  const aMarket: TsgcTraderGateMarket;
  out aPosition: TsgcTraderPosition): Boolean;

implementation

function DoFloat(const aText: string): Double;
begin
  Result := StrToFloatDef(aText, 0, TFormatSettings.Invariant);
end;

{ TsgcTraderGateMarket }

function TsgcTraderGateMarket.Init(const aInstrument: TsgcTraderInstrument;
  const aQtyStep: TsgcTraderDecimal): Boolean;
begin
  Symbol := aInstrument.Symbol.ToString;
  Native := aInstrument.NativeSymbol;
  Futures := aInstrument.Kind = tmkLinearPerp;
  PriceStep := aInstrument.PriceTick;
  QtyStep := aQtyStep;
  BaseLot := aInstrument.LotStep;
  Multiplier := aInstrument.ContractSize.ToDouble;
  Result := (PriceStep.Sign > 0) and (QtyStep.Sign > 0) and (BaseLot.Sign > 0)
    and PriceGrid.Init(PriceStep) and QtyGrid.Init(QtyStep);
end;

{ TsgcTraderGateBookUpdate }

procedure TsgcTraderGateBookUpdate.Init(aCapacity: Integer);
begin
  if aCapacity < 16 then
    aCapacity := 16;
  SetLength(Bids, aCapacity);
  SetLength(Asks, aCapacity);
  BidCount := 0;
  AskCount := 0;
end;

function TsgcTraderGateBookUpdate.SeqInfo(aDepth: Integer)
  : TsgcTraderBookSeqInfo;
begin
  Result := Default (TsgcTraderBookSeqInfo);
  Result.FirstId := FirstId;
  Result.LastId := LastId;
  Result.IsSnapshot := Full;
  Result.EventTime := Time;
  Result.Depth := aDepth;
end;

{ intervals }

function sgcTraderGateIntervalText(aInterval: TsgcTraderInterval;
  aFutures: Boolean): string;
begin
  case aInterval of
    ti1m:
      Result := '1m';
    ti5m:
      Result := '5m';
    ti15m:
      Result := '15m';
    ti30m:
      Result := '30m';
    ti1h:
      Result := '1h';
    ti4h:
      Result := '4h';
    ti1d:
      Result := '1d';
    // ... futures 1w is the natural week; the spot 7d alignment is not
    // ... documented, so spot has no weekly bars here
    ti1w:
      if aFutures then
        Result := '1w'
      else
        Result := '';
  else
    Result := '';
  end;
end;

function sgcTraderGateTryTextToInterval(const aText: string;
  out aInterval: TsgcTraderInterval): Boolean;
var
  i: TsgcTraderInterval;
begin
  Result := False;
  aInterval := ti1m;
  if aText = '' then
    Exit;
  for i := Low(TsgcTraderInterval) to High(TsgcTraderInterval) do
    if sgcTraderGateIntervalText(i, True) = aText then
    begin
      aInterval := i;
      Exit(True);
    end;
end;

function sgcTraderGateMulDecimal(const A, B: TsgcTraderDecimal)
  : TsgcTraderDecimal;
var
  vMantissa: Int64;
  vScale: Integer;
begin
  vMantissa := A.Mantissa * B.Mantissa;
  vScale := A.Scale + B.Scale;
  while (vScale > 0) and (vMantissa mod 10 = 0) do
  begin
    vMantissa := vMantissa div 10;
    Dec(vScale);
  end;
  if vScale > 18 then
    raise EsgcTraderGateVenue.Create('Gate: decimal out of range');
  Result := TsgcTraderDecimal.Create(vMantissa, Byte(vScale));
end;

{ REST }

function DoText(aObject: TJSONObject; const aName: string): string;
var
  vValue: TJSONValue;
begin
  vValue := aObject.GetValue(aName);
  if (vValue = nil) or (vValue is TJSONNull) then
    Result := ''
  else if vValue is TJSONString then
    Result := TJSONString(vValue).Value
  else
    Result := vValue.ToString;
end;

function DoDecimalOr(const aText: string; const aDefault: TsgcTraderDecimal)
  : TsgcTraderDecimal;
begin
  if (aText = '') or not TsgcTraderDecimal.TryParse(aText, Result) then
    Result := aDefault;
end;

function sgcTraderGateRestError(const aBody: string): string;
var
  vValue: TJSONValue;
begin
  Result := '';
  vValue := TJSONObject.ParseJSONValue(aBody);
  try
    if (vValue is TJSONObject) and (TJSONObject(vValue).GetValue('label') <> nil)
    then
      Result := DoText(TJSONObject(vValue), 'label') + ': ' +
        DoText(TJSONObject(vValue), 'message');
  finally
    vValue.Free;
  end;
end;

function DoParseArray(const aBody, aWhat: string): TJSONArray;
var
  vValue: TJSONValue;
  vError: string;
begin
  vValue := TJSONObject.ParseJSONValue(aBody);
  if vValue is TJSONArray then
    Exit(TJSONArray(vValue));
  vValue.Free;
  vError := sgcTraderGateRestError(aBody);
  if vError = '' then
    vError := 'malformed ' + aWhat;
  raise EsgcTraderGateVenue.Create('Gate: ' + vError);
end;

function sgcTraderGateParseSpotPairs(const aBody, aBrokerId: string)
  : TsgcTraderGateInstruments;
var
  vArray: TJSONArray;
  vValue: TJSONValue;
  vObject: TJSONObject;
  vItem: TsgcTraderGateInstrument;
  vId, vBase, vQuote: string;
  vFee: TsgcTraderDecimal;
  vPrecision, vAmountPrecision: Integer;
begin
  Result.Items := nil;
  Result.Skipped := 0;
  vArray := DoParseArray(aBody, 'currency pairs');
  try
    for vValue in vArray do
    begin
      if not(vValue is TJSONObject) then
      begin
        Inc(Result.Skipped);
        Continue;
      end;
      vObject := TJSONObject(vValue);
      vId := DoText(vObject, 'id');
      vBase := DoText(vObject, 'base');
      vQuote := DoText(vObject, 'quote');
      vPrecision := StrToIntDef(DoText(vObject, 'precision'), -1);
      vAmountPrecision := StrToIntDef(DoText(vObject, 'amount_precision'), -1);
      // ... pre-market pairs and names that are not BASE_QUOTE are skipped
      if (DoText(vObject, 'type') = 'premarket') or (vBase = '') or
        (vQuote = '') or (vId <> vBase + '_' + vQuote) or (vPrecision < 0) or
        (vPrecision > 18) or (vAmountPrecision < 0) or (vAmountPrecision > 18)
      then
      begin
        Inc(Result.Skipped);
        Continue;
      end;
      vItem := Default (TsgcTraderGateInstrument);
      vItem.Instrument.BrokerId := aBrokerId;
      vItem.Instrument.Symbol.Base := vBase;
      vItem.Instrument.Symbol.Quote := vQuote;
      vItem.Instrument.Symbol.Settle := '';
      vItem.Instrument.Symbol.Kind := tmkSpot;
      vItem.Instrument.NativeSymbol := vId;
      vItem.Instrument.Kind := tmkSpot;
      vItem.Instrument.PriceTick := TsgcTraderDecimal.Create(1,
        Byte(vPrecision));
      vItem.Instrument.LotStep := TsgcTraderDecimal.Create(1,
        Byte(vAmountPrecision));
      vItem.Instrument.MinQty := DoDecimalOr(DoText(vObject, 'min_base_amount'),
        vItem.Instrument.LotStep);
      vItem.Instrument.MaxQty := DoDecimalOr(DoText(vObject, 'max_base_amount'),
        TsgcTraderDecimal.Zero);
      vItem.Instrument.MinNotional :=
        DoDecimalOr(DoText(vObject, 'min_quote_amount'),
        TsgcTraderDecimal.Zero);
      vItem.Instrument.ContractSize := TsgcTraderDecimal.Create(1, 0);
      vItem.Instrument.MaxLeverage := 1;
      if DoText(vObject, 'trade_status') = 'tradable' then
        vItem.Instrument.Status := tisTrading
      else
        vItem.Instrument.Status := tisHalted;
      // ... fee is the public default rate in percent ("0.2" = 0.2 %)
      vFee := DoDecimalOr(DoText(vObject, 'fee'), TsgcTraderDecimal.Zero);
      if vFee.Scale <= 16 then
        vFee := TsgcTraderDecimal.Create(vFee.Mantissa, vFee.Scale + 2)
      else
        vFee := TsgcTraderDecimal.Zero;
      sgcTraderSetFees(vItem.Instrument, vFee, vFee, True);
      vItem.QtyStep := vItem.Instrument.LotStep;
      Result.Items := Result.Items + [vItem];
    end;
  finally
    vArray.Free;
  end;
end;

function sgcTraderGateParseContracts(const aBody, aBrokerId: string)
  : TsgcTraderGateInstruments;
var
  vArray: TJSONArray;
  vValue: TJSONValue;
  vObject: TJSONObject;
  vItem: TsgcTraderGateInstrument;
  vName, vStatus: string;
  vParts: TArray<string>;
  vTick, vMultiplier, vStep, vMin, vMax, vMaker, vTaker: TsgcTraderDecimal;
begin
  Result.Items := nil;
  Result.Skipped := 0;
  vArray := DoParseArray(aBody, 'contracts');
  try
    for vValue in vArray do
    begin
      if not(vValue is TJSONObject) then
      begin
        Inc(Result.Skipped);
        Continue;
      end;
      vObject := TJSONObject(vValue);
      vName := DoText(vObject, 'name');
      vParts := vName.Split(['_']);
      vStatus := DoText(vObject, 'status');
      // ... linear (direct) USDT contracts only; inverse, pre-market and
      // ... delisted ones are skipped
      if (Length(vParts) <> 2) or (vParts[0] = '') or (vParts[1] <> 'USDT') or
        (DoText(vObject, 'type') <> 'direct') or
        (DoText(vObject, 'is_pre_market') = 'true') or (vStatus = 'delisted') or
        not TsgcTraderDecimal.TryParse(DoText(vObject, 'order_price_round'),
        vTick) or not TsgcTraderDecimal.TryParse
        (DoText(vObject, 'quanto_multiplier'), vMultiplier) or (vTick.Sign <= 0)
        or (vMultiplier.Sign <= 0) then
      begin
        Inc(Result.Skipped);
        Continue;
      end;
      vMin := DoDecimalOr(DoText(vObject, 'order_size_min'),
        TsgcTraderDecimal.Create(1, 0));
      if DoText(vObject, 'enable_decimal') = 'true' then
        vStep := TsgcTraderDecimal.Create(1, vMin.Scale)
      else
        vStep := TsgcTraderDecimal.Create(1, 0);
      vMax := DoDecimalOr(DoText(vObject, 'order_size_max'),
        TsgcTraderDecimal.Zero);
      vItem := Default (TsgcTraderGateInstrument);
      vItem.Instrument.BrokerId := aBrokerId;
      vItem.Instrument.Symbol.Base := vParts[0];
      vItem.Instrument.Symbol.Quote := 'USDT';
      vItem.Instrument.Symbol.Settle := 'USDT';
      vItem.Instrument.Symbol.Kind := tmkLinearPerp;
      vItem.Instrument.NativeSymbol := vName;
      vItem.Instrument.Kind := tmkLinearPerp;
      vItem.Instrument.PriceTick := vTick;
      vItem.Instrument.ContractSize := vMultiplier;
      vItem.Instrument.LotStep := sgcTraderGateMulDecimal(vStep, vMultiplier);
      vItem.Instrument.MinQty := sgcTraderGateMulDecimal(vMin, vMultiplier);
      vItem.Instrument.MaxQty := sgcTraderGateMulDecimal(vMax, vMultiplier);
      vItem.Instrument.MinNotional := TsgcTraderDecimal.Zero;
      vItem.Instrument.MaxLeverage :=
        Trunc(DoFloat(DoText(vObject, 'leverage_max')));
      if vStatus = 'trading' then
        vItem.Instrument.Status := tisTrading
      else
        vItem.Instrument.Status := tisHalted;
      vMaker := DoDecimalOr(DoText(vObject, 'maker_fee_rate'),
        TsgcTraderDecimal.Zero);
      vTaker := DoDecimalOr(DoText(vObject, 'taker_fee_rate'),
        TsgcTraderDecimal.Zero);
      sgcTraderSetFees(vItem.Instrument, vMaker, vTaker, True);
      vItem.QtyStep := vStep;
      Result.Items := Result.Items + [vItem];
    end;
  finally
    vArray.Free;
  end;
end;

function sgcTraderGateParseServerTime(const aBody: string): Int64;
var
  vValue: TJSONValue;
begin
  Result := 0;
  vValue := TJSONObject.ParseJSONValue(aBody);
  try
    if vValue is TJSONObject then
      Result := StrToInt64Def(DoText(TJSONObject(vValue), 'server_time'), 0);
  finally
    vValue.Free;
  end;
  if Result <= 0 then
    raise EsgcTraderGateVenue.Create('Gate: malformed server time');
end;

function sgcTraderGateParseSpotCandles(const aBody: string)
  : TArray<TsgcTraderCandle>;
var
  vArray, vRow: TJSONArray;
  vValue: TJSONValue;
  vCandle: TsgcTraderCandle;
begin
  Result := nil;
  vArray := DoParseArray(aBody, 'candlesticks');
  try
    for vValue in vArray do
    begin
      if not(vValue is TJSONArray) or (TJSONArray(vValue).Count < 7) then
        raise EsgcTraderGateVenue.Create('Gate: malformed candlestick row');
      vRow := TJSONArray(vValue);
      vCandle := Default (TsgcTraderCandle);
      vCandle.OpenTime := StrToInt64Def(vRow.Items[0].Value, 0) * 1000;
      vCandle.Close := DoFloat(vRow.Items[2].Value);
      vCandle.High := DoFloat(vRow.Items[3].Value);
      vCandle.Low := DoFloat(vRow.Items[4].Value);
      vCandle.Open := DoFloat(vRow.Items[5].Value);
      vCandle.Volume := DoFloat(vRow.Items[6].Value);
      vCandle.Closed := (vRow.Count < 8) or (vRow.Items[7].Value = 'true');
      Result := Result + [vCandle];
    end;
  finally
    vArray.Free;
  end;
end;

function sgcTraderGateParseFuturesCandles(const aBody: string;
  aMultiplier: Double; aIntervalMs, aNowMs: Int64): TArray<TsgcTraderCandle>;
var
  vArray: TJSONArray;
  vValue: TJSONValue;
  vObject: TJSONObject;
  vCandle: TsgcTraderCandle;
begin
  Result := nil;
  vArray := DoParseArray(aBody, 'candlesticks');
  try
    for vValue in vArray do
    begin
      if not(vValue is TJSONObject) then
        raise EsgcTraderGateVenue.Create('Gate: malformed candlestick');
      vObject := TJSONObject(vValue);
      vCandle := Default (TsgcTraderCandle);
      vCandle.OpenTime := StrToInt64Def(DoText(vObject, 't'), 0) * 1000;
      vCandle.Open := DoFloat(DoText(vObject, 'o'));
      vCandle.High := DoFloat(DoText(vObject, 'h'));
      vCandle.Low := DoFloat(DoText(vObject, 'l'));
      vCandle.Close := DoFloat(DoText(vObject, 'c'));
      vCandle.Volume := DoFloat(DoText(vObject, 'v')) * aMultiplier;
      vCandle.Closed := vCandle.OpenTime + aIntervalMs <= aNowMs;
      Result := Result + [vCandle];
    end;
  finally
    vArray.Free;
  end;
end;

{ WebSocket }

// the integer part of a time text ("1795780223191.124000" or a number)
function DoRangeInt(const aRange: TsgcTraderJSONScanRange;
  out aValue: Int64): Boolean;
var
  vRange: TsgcTraderJSONScanRange;
  i: Integer;
begin
  vRange := aRange;
  for i := 0 to vRange.Len - 1 do
    if vRange.Text[i] = '.' then
    begin
      vRange.Len := i;
      Break;
    end;
  Result := vRange.TryToInt64(aValue);
end;

function DoReadInt(var aScan: TsgcTraderJSONScan; out aValue: Int64): Boolean;
var
  vText: TsgcTraderJSONScanRange;
begin
  Result := aScan.ReadText(vText) and DoRangeInt(vText, aValue);
end;

function DoReadDouble(var aScan: TsgcTraderJSONScan;
  out aValue: Double): Boolean;
var
  vText: TsgcTraderJSONScanRange;
begin
  Result := aScan.ReadText(vText) and vText.TryToDouble(aValue);
end;

function DoReadDecimal(var aScan: TsgcTraderJSONScan;
  out aValue: TsgcTraderDecimal): Boolean;
var
  vText: TsgcTraderJSONScanRange;
begin
  Result := aScan.ReadText(vText) and vText.TryToDecimal(aValue);
end;

// the members of one result object that route a message
function DoRouteObject(var aScan: TsgcTraderJSONScan;
  var aRoute: TsgcTraderGateRoute): Boolean;
var
  vKey, vText: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
  vName: string;
  i, j: Integer;
begin
  Result := False;
  vFirst := True;
  repeat
    case aScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Match('s') or vKey.Match('n') then
    begin
      vOK := aScan.ReadText(vText);
      vName := vText.ToString;
      if vKey.Match('s') then
      begin
        // ... obu stream name ob.BTC_USDT.400
        i := Pos('.', vName);
        j := LastDelimiter('.', vName);
        if (i > 0) and (j > i) then
          aRoute.Native := Copy(vName, i + 1, j - i - 1);
      end
      else
      begin
        // ... candle name 1m_BTC_USDT
        i := Pos('_', vName);
        if i > 0 then
        begin
          aRoute.Interval := Copy(vName, 1, i - 1);
          aRoute.Native := Copy(vName, i + 1, MaxInt);
        end;
      end;
    end
    else if vKey.Match('currency_pair') or vKey.Match('contract') then
    begin
      vOK := aScan.ReadString(vText);
      if vOK then
        aRoute.Native := vText.ToString;
    end
    else if vKey.Match('status') then
    begin
      vOK := aScan.ReadText(vText);
      if vOK then
        aRoute.Status := vText.ToString;
    end
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := True;
end;

function DoRouteResult(var aScan: TsgcTraderJSONScan;
  var aRoute: TsgcTraderGateRoute): Boolean;
var
  vItem, vRouted: Boolean;
begin
  if aScan.BeginObject then
    Exit(DoRouteObject(aScan, aRoute));
  if not aScan.BeginArray then
    Exit(aScan.SkipValue);
  Result := False;
  vItem := True;
  vRouted := False;
  repeat
    case aScan.NextElement(vItem) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if not vRouted and aScan.BeginObject then
    begin
      if not DoRouteObject(aScan, aRoute) then
        Exit;
      vRouted := True;
    end
    else if not aScan.SkipValue then
      Exit;
  until False;
  Result := True;
end;

function DoRouteError(var aScan: TsgcTraderJSONScan;
  var aRoute: TsgcTraderGateRoute): Boolean;
var
  vKey, vText: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
begin
  // ... "error": null on success, an object (code, message) on failure
  if not aScan.BeginObject then
    Exit(aScan.SkipValue);
  Result := False;
  vFirst := True;
  repeat
    case aScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Match('message') then
    begin
      vOK := aScan.ReadText(vText);
      if vOK then
        aRoute.Error := vText.ToString;
    end
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  if aRoute.Error = '' then
    aRoute.Error := 'error';
  Result := True;
end;

function sgcTraderGateRoute(const aRaw: string;
  out aRoute: TsgcTraderGateRoute): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey, vText: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
  vName: string;
begin
  Result := False;
  aRoute := Default (TsgcTraderGateRoute);
  vScan.Init(aRaw);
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
    if vKey.Match('channel') then
    begin
      vOK := vScan.ReadString(vText);
      vName := vText.ToString;
      aRoute.ChannelName := vName;
      if vName.EndsWith('.obu') then
        aRoute.Channel := gchBook
      else if vName.EndsWith('.trades') then
        aRoute.Channel := gchTrades
      else if vName.EndsWith('.tickers') then
        aRoute.Channel := gchTicker
      else if vName.EndsWith('.candlesticks') then
        aRoute.Channel := gchCandles
      else if vName.EndsWith('.pong') then
        aRoute.Channel := gchPong
      else
        aRoute.Channel := gchOther;
    end
    else if vKey.Match('event') then
    begin
      vOK := vScan.ReadString(vText);
      aRoute.Event := vText.ToString;
    end
    else if vKey.Match('time_ms') then
      vOK := DoReadInt(vScan, aRoute.TimeMs)
    else if vKey.Match('error') then
      vOK := DoRouteError(vScan, aRoute)
    else if vKey.Match('result') then
      vOK := DoRouteResult(vScan, aRoute)
    else
      vOK := vScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := aRoute.Channel <> gchNone;
end;

// moves the scanner to the value of the top level member "result"
function DoFindResult(var aScan: TsgcTraderJSONScan;
  const aRaw: string): Boolean;
var
  vKey: TsgcTraderJSONScanRange;
  vFirst: Boolean;
begin
  Result := False;
  aScan.Init(aRaw);
  if not aScan.BeginObject then
    Exit;
  vFirst := True;
  repeat
    case aScan.NextMember(vFirst, vKey) of
      jssError, jssEnd:
        Exit;
    end;
    if vKey.Match('result') then
      Exit(True);
    if not aScan.SkipValue then
      Exit;
  until False;
end;

function DoReadLevels(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderGateMarket; var aLevels: TArray<TsgcTraderBookLevel>;
  var aCount: Integer): Boolean;
var
  vText: TsgcTraderJSONScanRange;
  vItem, vPair: Boolean;
  vLevel: TsgcTraderBookLevel;
begin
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
    if not aScan.BeginArray then
      Exit;
    vPair := True;
    if (aScan.NextElement(vPair) <> jssItem) or not aScan.ReadText(vText) or
      not vText.TryToTicks(aMarket.PriceGrid, vLevel.PriceTicks) then
      Exit;
    if (aScan.NextElement(vPair) <> jssItem) or not aScan.ReadText(vText) or
      not vText.TryToTicks(aMarket.QtyGrid, vLevel.QtyLots) then
      Exit;
    if aScan.NextElement(vPair) <> jssEnd then
      Exit;
    if aCount >= Length(aLevels) then
      SetLength(aLevels, 2 * aCount + 16);
    aLevels[aCount] := vLevel;
    Inc(aCount);
  until False;
  Result := True;
end;

function sgcTraderGateParseBook(const aRaw: string;
  const aMarket: TsgcTraderGateMarket;
  var aBook: TsgcTraderGateBookUpdate): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
begin
  Result := False;
  aBook.BidCount := 0;
  aBook.AskCount := 0;
  aBook.Full := False;
  aBook.FirstId := 0;
  aBook.LastId := 0;
  aBook.Time := 0;
  if not DoFindResult(vScan, aRaw) or not vScan.BeginObject then
    Exit;
  vFirst := True;
  repeat
    case vScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Match('full') then
      vOK := vScan.ReadBoolean(aBook.Full)
    else if vKey.Match('U') then
      vOK := vScan.ReadInt64(aBook.FirstId)
    else if vKey.Match('u') then
      vOK := vScan.ReadInt64(aBook.LastId)
    else if vKey.Match('t') then
      vOK := DoReadInt(vScan, aBook.Time)
    else if vKey.Match('b') then
      vOK := DoReadLevels(vScan, aMarket, aBook.Bids, aBook.BidCount)
    else if vKey.Match('a') then
      vOK := DoReadLevels(vScan, aMarket, aBook.Asks, aBook.AskCount)
    else
      vOK := vScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := aBook.LastId > 0;
end;

function DoReadTrade(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderGateMarket; out aTrade: TsgcTraderTrade;
  out aMine: Boolean): Boolean;
var
  vKey, vText: TsgcTraderJSONScanRange;
  vFirst, vOK, vNeg: Boolean;
  vId, vLots: Int64;
begin
  Result := False;
  aTrade := Default (TsgcTraderTrade);
  aTrade.Symbol := aMarket.Symbol;
  aMine := False;
  vFirst := True;
  repeat
    case aScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Match('currency_pair') or vKey.Match('contract') then
    begin
      vOK := aScan.ReadString(vText);
      aMine := vOK and vText.Match(aMarket.Native);
    end
    else if vKey.Match('id') then
    begin
      vOK := aScan.ReadInt64(vId);
      if vOK then
        aTrade.TradeId := IntToStr(vId);
    end
    else if vKey.Match('create_time_ms') then
      vOK := DoReadInt(aScan, aTrade.Time)
    else if vKey.Match('side') then
    begin
      vOK := aScan.ReadString(vText);
      if vText.Match('sell') then
        aTrade.Side := tsSell
      else
        aTrade.Side := tsBuy;
    end
    else if vKey.Match('price') then
      vOK := DoReadDecimal(aScan, aTrade.Price)
    else if vKey.Match('amount') then
      // ... spot: base units
      vOK := DoReadDecimal(aScan, aTrade.Qty)
    else if vKey.Match('size') then
    begin
      // ... futures: contracts, a string or a number, negative for a sell
      vOK := aScan.ReadText(vText);
      vNeg := vOK and (vText.Len > 0) and (vText.Text[0] = '-');
      if vNeg then
      begin
        Inc(vText.Text);
        Dec(vText.Len);
      end;
      vOK := vOK and vText.TryToTicks(aMarket.QtyGrid, vLots);
      if vOK then
      begin
        aTrade.Qty := TsgcTraderDecimal.FromTicks(vLots, aMarket.BaseLot);
        if vNeg then
          aTrade.Side := tsSell
        else
          aTrade.Side := tsBuy;
      end;
    end
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := (aTrade.TradeId <> '') and (aTrade.Price.Sign > 0) and
    (aTrade.Qty.Sign > 0);
end;

function sgcTraderGateParseTrades(const aRaw: string;
  const aMarket: TsgcTraderGateMarket;
  out aTrades: TArray<TsgcTraderTrade>): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vTrade: TsgcTraderTrade;
  vItem, vMine: Boolean;
begin
  Result := False;
  aTrades := nil;
  if not DoFindResult(vScan, aRaw) then
    Exit;
  if vScan.BeginObject then
  begin
    if not DoReadTrade(vScan, aMarket, vTrade, vMine) then
      Exit;
    if vMine then
      aTrades := [vTrade];
    Exit(True);
  end;
  if not vScan.BeginArray then
    Exit;
  vItem := True;
  repeat
    case vScan.NextElement(vItem) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if not vScan.BeginObject or not DoReadTrade(vScan, aMarket, vTrade, vMine)
    then
      Exit;
    if vMine then
      aTrades := aTrades + [vTrade];
  until False;
  Result := True;
end;

function DoReadTicker(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderGateMarket; var aTicker: TsgcTraderTicker;
  var aFunding: TsgcTraderFunding; var aHasFunding: Boolean): Boolean;
var
  vKey, vText: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
  vTime: Int64;
begin
  Result := False;
  vFirst := True;
  repeat
    case aScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Match('currency_pair') or vKey.Match('contract') then
    begin
      vOK := aScan.ReadString(vText);
      if vOK and not vText.Match(aMarket.Native) then
        Exit;
    end
    else if vKey.Match('last') then
      vOK := DoReadDouble(aScan, aTicker.Last)
    else if vKey.Match('highest_bid') then
      vOK := DoReadDouble(aScan, aTicker.Bid)
    else if vKey.Match('lowest_ask') then
      vOK := DoReadDouble(aScan, aTicker.Ask)
    else if vKey.Match('high_24h') then
      vOK := DoReadDouble(aScan, aTicker.High24h)
    else if vKey.Match('low_24h') then
      vOK := DoReadDouble(aScan, aTicker.Low24h)
    else if vKey.Match('change_percentage') then
      vOK := DoReadDouble(aScan, aTicker.Change24hPct)
    else if vKey.Match('base_volume') or vKey.Match('volume_24h_base') then
      vOK := DoReadDouble(aScan, aTicker.Volume24h)
    else if vKey.Match('quote_volume') or vKey.Match('volume_24h_quote') then
      vOK := DoReadDouble(aScan, aTicker.QuoteVolume24h)
    else if vKey.Match('t') then
    begin
      vOK := DoReadInt(aScan, vTime);
      if vOK then
        aTicker.Time := vTime;
    end
    else if aMarket.Futures and vKey.Match('mark_price') then
      vOK := DoReadDouble(aScan, aFunding.MarkPrice)
    else if aMarket.Futures and vKey.Match('index_price') then
      vOK := DoReadDouble(aScan, aFunding.IndexPrice)
    else if aMarket.Futures and vKey.Match('funding_rate') then
    begin
      vOK := DoReadDouble(aScan, aFunding.Rate);
      aHasFunding := vOK;
    end
    else if aMarket.Futures and vKey.Match('funding_next_apply') then
    begin
      vOK := DoReadInt(aScan, vTime);
      if vOK then
        aFunding.NextTime := vTime * 1000;
    end
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := True;
end;

function sgcTraderGateParseTicker(const aRaw: string;
  const aMarket: TsgcTraderGateMarket; var aTicker: TsgcTraderTicker;
  var aFunding: TsgcTraderFunding; out aHasFunding: Boolean): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vRoute: TsgcTraderGateRoute;
  vItem, vDone: Boolean;
begin
  Result := False;
  aHasFunding := False;
  aTicker.Symbol := aMarket.Symbol;
  aFunding.Symbol := aMarket.Symbol;
  if sgcTraderGateRoute(aRaw, vRoute) and (vRoute.TimeMs > 0) then
    aTicker.Time := vRoute.TimeMs;
  if not DoFindResult(vScan, aRaw) then
    Exit;
  if vScan.BeginObject then
    Exit(DoReadTicker(vScan, aMarket, aTicker, aFunding, aHasFunding));
  if not vScan.BeginArray then
    Exit;
  vItem := True;
  vDone := False;
  repeat
    case vScan.NextElement(vItem) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vDone then
    begin
      if not vScan.SkipValue then
        Exit;
    end
    else
    begin
      if not vScan.BeginObject or not DoReadTicker(vScan, aMarket, aTicker,
        aFunding, aHasFunding) then
        Exit;
      vDone := True;
    end;
  until False;
  Result := vDone;
end;

function DoReadCandle(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderGateMarket; out aCandle: TsgcTraderCandle;
  out aName: string): Boolean;
var
  vKey, vText: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
  vTime: Int64;
  vValue: Double;
begin
  Result := False;
  aCandle := Default (TsgcTraderCandle);
  aName := '';
  vFirst := True;
  repeat
    case aScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Match('t') then
    begin
      vOK := DoReadInt(aScan, vTime);
      aCandle.OpenTime := vTime * 1000;
    end
    else if vKey.Match('o') then
      vOK := DoReadDouble(aScan, aCandle.Open)
    else if vKey.Match('h') then
      vOK := DoReadDouble(aScan, aCandle.High)
    else if vKey.Match('l') then
      vOK := DoReadDouble(aScan, aCandle.Low)
    else if vKey.Match('c') then
      vOK := DoReadDouble(aScan, aCandle.Close)
    else if vKey.Match('v') and aMarket.Futures then
    begin
      // ... futures: contracts
      vOK := DoReadDouble(aScan, vValue);
      aCandle.Volume := vValue * aMarket.Multiplier;
    end
    else if vKey.Match('a') and not aMarket.Futures then
      // ... spot: base amount (v is the quote volume)
      vOK := DoReadDouble(aScan, aCandle.Volume)
    else if vKey.Match('w') then
      vOK := aScan.ReadBoolean(aCandle.Closed)
    else if vKey.Match('n') then
    begin
      vOK := aScan.ReadString(vText);
      aName := vText.ToString;
    end
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := aCandle.OpenTime > 0;
end;

function sgcTraderGateParseCandles(const aRaw: string;
  const aMarket: TsgcTraderGateMarket; out aInterval: TsgcTraderInterval;
  out aCandles: TArray<TsgcTraderCandle>): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vCandle: TsgcTraderCandle;
  vName: string;
  vItem: Boolean;
  i: Integer;

  function DoAccept: Boolean;
  begin
    i := Pos('_', vName);
    Result := (i > 0) and (Copy(vName, i + 1, MaxInt) = aMarket.Native) and
      sgcTraderGateTryTextToInterval(Copy(vName, 1, i - 1), aInterval);
  end;

begin
  Result := False;
  aCandles := nil;
  aInterval := ti1m;
  if not DoFindResult(vScan, aRaw) then
    Exit;
  if vScan.BeginObject then
  begin
    if not DoReadCandle(vScan, aMarket, vCandle, vName) or not DoAccept then
      Exit;
    aCandles := [vCandle];
    Exit(True);
  end;
  if not vScan.BeginArray then
    Exit;
  vItem := True;
  repeat
    case vScan.NextElement(vItem) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if not vScan.BeginObject or not DoReadCandle(vScan, aMarket, vCandle, vName)
      or not DoAccept then
      Exit;
    aCandles := aCandles + [vCandle];
  until False;
  Result := Length(aCandles) > 0;
end;

{ private half: the field names follow the Gate WebSocket v4 pages
  https://www.gate.com/docs/developers/apiv4/ws/en/ (spot.orders,
  spot.usertrades, spot.balances) and
  https://www.gate.com/docs/developers/futures/ws/en/ (futures.orders,
  futures.usertrades), and the APIv4 models of the official SDK
  (gateapi-python docs Order, FuturesOrder, Trade, MyFuturesTrade, Position,
  SpotAccount, FuturesAccount, AccountDetail) }

function DoMsOf(const aText: string): Int64;
var
  vText: string;
  vPos: Integer;
begin
  // ... "1605176741123.456" (spot push) or 1605176741123 (REST)
  vText := aText;
  vPos := Pos('.', vText);
  if vPos > 0 then
    vText := Copy(vText, 1, vPos - 1);
  Result := StrToInt64Def(vText, 0);
end;

function DoTimeMs(aObject: TJSONObject; const aMsName, aSecName: string): Int64;
begin
  Result := 0;
  if aMsName <> '' then
    Result := DoMsOf(DoText(aObject, aMsName));
  // ... the seconds fields carry a fraction on futures ("1546569968.184")
  if (Result = 0) and (aSecName <> '') then
    Result := Round(DoFloat(DoText(aObject, aSecName)) * 1000);
end;

function DoBool(aObject: TJSONObject; const aName: string): Boolean;
begin
  Result := SameText(DoText(aObject, aName), 'true');
end;

{ futures fees are JSON numbers: a small one may come in exponent form }
function DoNumber(const aText: string): TsgcTraderDecimal;
var
  vValue: Double;
begin
  if aText = '' then
    Exit(TsgcTraderDecimal.Zero);
  if TsgcTraderDecimal.TryParse(aText, Result) then
    Exit;
  vValue := StrToFloatDef(aText, 0, TFormatSettings.Invariant);
  if not TsgcTraderDecimal.TryParse(FormatFloat('0.##############', vValue,
    TFormatSettings.Invariant), Result) then
    Result := TsgcTraderDecimal.Zero;
end;

procedure DoCollectObjects(aValue: TJSONValue; aList: TList<TJSONObject>);
var
  vItem, vOrders: TJSONValue;
begin
  if aValue is TJSONArray then
  begin
    for vItem in TJSONArray(aValue) do
      DoCollectObjects(vItem, aList);
  end
  else if aValue is TJSONObject then
  begin
    vOrders := TJSONObject(aValue).GetValue('orders');
    if vOrders is TJSONArray then
      DoCollectObjects(vOrders, aList)
    else
      aList.Add(TJSONObject(aValue));
  end;
end;

{ the rows of a push (its result), of a REST list or one REST object;
  aRoot owns them }
function DoPrivateRows(const aRaw: string; out aRoot: TJSONValue)
  : TArray<TJSONObject>;
var
  vList: TList<TJSONObject>;
  vResult: TJSONValue;
begin
  Result := nil;
  aRoot := TJSONObject.ParseJSONValue(aRaw);
  if aRoot = nil then
    Exit;
  vList := TList<TJSONObject>.Create;
  try
    if (aRoot is TJSONObject) and (TJSONObject(aRoot).GetValue('channel') <> nil)
    then
      vResult := TJSONObject(aRoot).GetValue('result')
    else
      vResult := aRoot;
    if vResult <> nil then
      DoCollectObjects(vResult, vList);
    Result := vList.ToArray;
  finally
    vList.Free;
  end;
end;

function sgcTraderGateClientText(const aClientOrderId: string): string;
var
  vChar: Char;
begin
  Result := '';
  if (aClientOrderId = '') or
    (Length(aClientOrderId) > CS_SGCTRADER_GATE_TEXT_MAX) then
    Exit;
  for vChar in aClientOrderId do
    if not CharInSet(vChar, ['0' .. '9', 'A' .. 'Z', 'a' .. 'z', '_', '-', '.'])
    then
      Exit;
  Result := CS_SGCTRADER_GATE_TEXT_PREFIX + aClientOrderId;
end;

function sgcTraderGateClientIdOf(const aText: string): string;
begin
  if (Length(aText) > Length(CS_SGCTRADER_GATE_TEXT_PREFIX)) and
    SameText(Copy(aText, 1, Length(CS_SGCTRADER_GATE_TEXT_PREFIX)),
    CS_SGCTRADER_GATE_TEXT_PREFIX) then
    Result := Copy(aText, Length(CS_SGCTRADER_GATE_TEXT_PREFIX) + 1, MaxInt)
  else
    Result := '';
end;

function sgcTraderGateErrorLabel(const aBody: string): string;
var
  vValue: TJSONValue;
begin
  Result := '';
  vValue := TJSONObject.ParseJSONValue(aBody);
  try
    if vValue is TJSONObject then
      Result := DoText(TJSONObject(vValue), 'label');
  finally
    vValue.Free;
  end;
end;

function sgcTraderGateIsUnknownOrder(const aLabel: string): Boolean;
begin
  Result := SameText(aLabel, 'ORDER_NOT_FOUND') or
    SameText(aLabel, 'ORDER_CLOSED') or SameText(aLabel, 'ORDER_FINISHED') or
    SameText(aLabel, 'ORDER_CANCELLED');
end;

function sgcTraderGateTifText(const aOrder: TsgcTraderOrder): string;
begin
  if aOrder.OrderType = totMarket then
    Exit('ioc');
  case aOrder.TimeInForce of
    ttfIOC:
      Result := 'ioc';
    ttfFOK:
      Result := 'fok';
    ttfPostOnly:
      Result := 'poc';
  else
    Result := 'gtc';
  end;
end;

function sgcTraderGateContracts(const aQty: TsgcTraderDecimal;
  const aMarket: TsgcTraderGateMarket;
  out aContracts: TsgcTraderDecimal): Boolean;
var
  vLots: Int64;
begin
  if not aMarket.Futures then
  begin
    aContracts := aQty;
    Exit(aQty.Sign > 0);
  end;
  // ... base = lots * BaseLot, contracts = lots * contract step
  Result := (aMarket.BaseLot.Sign > 0) and (aMarket.QtyStep.Sign > 0) and
    aQty.TryToTicks(aMarket.BaseLot, vLots) and (vLots > 0);
  if Result then
    aContracts := TsgcTraderDecimal.FromTicks(vLots, aMarket.QtyStep)
  else
    aContracts := TsgcTraderDecimal.Zero;
end;

function sgcTraderGateBaseQty(const aSize: TsgcTraderDecimal;
  const aMarket: TsgcTraderGateMarket): TsgcTraderDecimal;
var
  vLots: Int64;
begin
  if not aMarket.Futures then
    Exit(aSize);
  if (aMarket.QtyStep.Sign > 0) and aSize.TryToTicks(aMarket.QtyStep, vLots)
  then
    Result := TsgcTraderDecimal.FromTicks(vLots, aMarket.BaseLot)
  else
    // ... off the contract step (not expected): the nearest base amount
    Result := DoNumber(FormatFloat('0.##############',
      aSize.ToDouble * aMarket.Multiplier, TFormatSettings.Invariant));
end;

function sgcTraderGateParseOrders(const aRaw: string; aFutures: Boolean)
  : TArray<TsgcTraderGateOrderRow>;
var
  vRoot: TJSONValue;
  vRows: TArray<TJSONObject>;
  vRow: TsgcTraderGateOrderRow;
  vSize: TsgcTraderDecimal;
  i: Integer;
begin
  Result := nil;
  vRows := DoPrivateRows(aRaw, vRoot);
  try
    for i := 0 to High(vRows) do
    begin
      vRow := Default (TsgcTraderGateOrderRow);
      vRow.OrderId := DoText(vRows[i], 'id');
      if vRow.OrderId = '' then
        Continue;
      vRow.Text := DoText(vRows[i], 'text');
      vRow.Price := DoDecimalOr(DoText(vRows[i], 'price'),
        TsgcTraderDecimal.Zero);
      vRow.Status := DoText(vRows[i], 'status');
      vRow.FinishAs := DoText(vRows[i], 'finish_as');
      vRow.Event := DoText(vRows[i], 'event');
      if aFutures then
      begin
        vRow.Native := DoText(vRows[i], 'contract');
        // ... size is signed: positive buy, negative sell
        vSize := DoDecimalOr(DoText(vRows[i], 'size'), TsgcTraderDecimal.Zero);
        if vSize.Sign < 0 then
          vRow.Side := tsSell
        else
          vRow.Side := tsBuy;
        vRow.Amount := vSize.Abs;
        vRow.Left := DoDecimalOr(DoText(vRows[i], 'left'),
          TsgcTraderDecimal.Zero).Abs;
        vRow.Filled := vRow.Amount - vRow.Left;
        vRow.AvgPrice := DoDecimalOr(DoText(vRows[i], 'fill_price'),
          TsgcTraderDecimal.Zero);
        vRow.Tif := DoText(vRows[i], 'tif');
        // ... price 0 with tif ioc is a market order
        if vRow.Price.IsZero then
          vRow.OrderType := 'market'
        else
          vRow.OrderType := 'limit';
        vRow.ReduceOnly := DoBool(vRows[i], 'is_reduce_only') or
          DoBool(vRows[i], 'is_close');
        vRow.CreateMs := DoTimeMs(vRows[i], 'create_time_ms', 'create_time');
        vRow.UpdateMs := DoTimeMs(vRows[i], 'finish_time_ms', 'finish_time');
      end
      else
      begin
        vRow.Native := DoText(vRows[i], 'currency_pair');
        if SameText(DoText(vRows[i], 'side'), 'sell') then
          vRow.Side := tsSell
        else
          vRow.Side := tsBuy;
        vRow.OrderType := DoText(vRows[i], 'type');
        vRow.Tif := DoText(vRows[i], 'time_in_force');
        vRow.Amount := DoDecimalOr(DoText(vRows[i], 'amount'),
          TsgcTraderDecimal.Zero);
        vRow.Left := DoDecimalOr(DoText(vRows[i], 'left'),
          TsgcTraderDecimal.Zero);
        vRow.Filled := DoDecimalOr(DoText(vRows[i], 'filled_amount'),
          vRow.Amount - vRow.Left);
        vRow.AvgPrice := DoDecimalOr(DoText(vRows[i], 'avg_deal_price'),
          TsgcTraderDecimal.Zero);
        vRow.CreateMs := DoTimeMs(vRows[i], 'create_time_ms', 'create_time');
        vRow.UpdateMs := DoTimeMs(vRows[i], 'update_time_ms', 'update_time');
      end;
      if vRow.UpdateMs = 0 then
        vRow.UpdateMs := vRow.CreateMs;
      Result := Result + [vRow];
    end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderGateParseFills(const aRaw: string; aFutures: Boolean)
  : TArray<TsgcTraderGateFillRow>;
var
  vRoot: TJSONValue;
  vRows: TArray<TJSONObject>;
  vRow: TsgcTraderGateFillRow;
  vSize: TsgcTraderDecimal;
  vPos, i: Integer;
begin
  Result := nil;
  vRows := DoPrivateRows(aRaw, vRoot);
  try
    for i := 0 to High(vRows) do
    begin
      vRow := Default (TsgcTraderGateFillRow);
      vRow.TradeId := DoText(vRows[i], 'id');
      if vRow.TradeId = '' then
        Continue;
      vRow.OrderId := DoText(vRows[i], 'order_id');
      vRow.Text := DoText(vRows[i], 'text');
      vRow.Price := DoDecimalOr(DoText(vRows[i], 'price'),
        TsgcTraderDecimal.Zero);
      vRow.Fee := DoNumber(DoText(vRows[i], 'fee'));
      vRow.Maker := SameText(DoText(vRows[i], 'role'), 'maker');
      vRow.TimeMs := DoTimeMs(vRows[i], 'create_time_ms', 'create_time');
      if aFutures then
      begin
        vRow.Native := DoText(vRows[i], 'contract');
        vSize := DoDecimalOr(DoText(vRows[i], 'size'), TsgcTraderDecimal.Zero);
        if vSize.Sign < 0 then
          vRow.Side := tsSell
        else
          vRow.Side := tsBuy;
        vRow.Amount := vSize.Abs;
        // ... futures fees are paid in the settle currency
        vRow.FeeCurrency := CS_SGCTRADER_GATE_SETTLE_ASSET;
      end
      else
      begin
        vRow.Native := DoText(vRows[i], 'currency_pair');
        if SameText(DoText(vRows[i], 'side'), 'sell') then
          vRow.Side := tsSell
        else
          vRow.Side := tsBuy;
        vRow.Amount := DoDecimalOr(DoText(vRows[i], 'amount'),
          TsgcTraderDecimal.Zero);
        vRow.FeeCurrency := DoText(vRows[i], 'fee_currency');
        // ... the push may leave it out: the fee is taken from what the
        // ... fill receives (base on a buy, quote on a sell)
        if vRow.FeeCurrency = '' then
        begin
          vPos := Pos('_', vRow.Native);
          if vPos > 0 then
          begin
            if vRow.Side = tsBuy then
              vRow.FeeCurrency := Copy(vRow.Native, 1, vPos - 1)
            else
              vRow.FeeCurrency := Copy(vRow.Native, vPos + 1, MaxInt);
          end;
        end;
      end;
      Result := Result + [vRow];
    end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderGateParsePositions(const aRaw: string)
  : TArray<TsgcTraderGatePositionRow>;
var
  vRoot: TJSONValue;
  vRows: TArray<TJSONObject>;
  vRow: TsgcTraderGatePositionRow;
  i: Integer;
begin
  Result := nil;
  vRows := DoPrivateRows(aRaw, vRoot);
  try
    for i := 0 to High(vRows) do
    begin
      vRow := Default (TsgcTraderGatePositionRow);
      vRow.Native := DoText(vRows[i], 'contract');
      if vRow.Native = '' then
        Continue;
      vRow.Size := DoDecimalOr(DoText(vRows[i], 'size'),
        TsgcTraderDecimal.Zero);
      vRow.EntryPrice := DoDecimalOr(DoText(vRows[i], 'entry_price'),
        TsgcTraderDecimal.Zero);
      vRow.MarkPrice := DoDecimalOr(DoText(vRows[i], 'mark_price'),
        TsgcTraderDecimal.Zero);
      vRow.LiquidationPrice := DoDecimalOr(DoText(vRows[i], 'liq_price'),
        TsgcTraderDecimal.Zero);
      vRow.UnrealizedPnL := DoFloat(DoText(vRows[i], 'unrealised_pnl'));
      vRow.Margin := DoFloat(DoText(vRows[i], 'margin'));
      vRow.Leverage := Trunc(DoFloat(DoText(vRows[i], 'leverage')));
      vRow.CrossLimit :=
        Trunc(DoFloat(DoText(vRows[i], 'cross_leverage_limit')));
      vRow.Mode := DoText(vRows[i], 'mode');
      vRow.UpdateMs := DoTimeMs(vRows[i], 'update_time_ms', 'update_time');
      Result := Result + [vRow];
    end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderGateParseSpotBalances(const aRaw: string)
  : TArray<TsgcTraderBalance>;
var
  vRoot: TJSONValue;
  vRows: TArray<TJSONObject>;
  vBalance: TsgcTraderBalance;
  vLocked: string;
  i: Integer;
begin
  Result := nil;
  vRows := DoPrivateRows(aRaw, vRoot);
  try
    for i := 0 to High(vRows) do
    begin
      vBalance := Default (TsgcTraderBalance);
      vBalance.Asset := UpperCase(DoText(vRows[i], 'currency'));
      if vBalance.Asset = '' then
        Continue;
      vBalance.Free := DoDecimalOr(DoText(vRows[i], 'available'),
        TsgcTraderDecimal.Zero);
      // ... REST spot accounts: locked; the spot.balances push: freeze
      vLocked := DoText(vRows[i], 'locked');
      if vLocked = '' then
        vLocked := DoText(vRows[i], 'freeze');
      vBalance.Locked := DoDecimalOr(vLocked, TsgcTraderDecimal.Zero);
      Result := Result + [vBalance];
    end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderGateParseFuturesAccount(const aBody: string)
  : TsgcTraderGateFuturesAccount;
var
  vValue: TJSONValue;
  vObject: TJSONObject;
begin
  Result := Default (TsgcTraderGateFuturesAccount);
  vValue := TJSONObject.ParseJSONValue(aBody);
  try
    if not(vValue is TJSONObject) then
      Exit;
    vObject := TJSONObject(vValue);
    if DoText(vObject, 'currency') = '' then
      Exit;
    // ... the same asset name as the futures wallets of the other venues
    Result.Balance.Asset := UpperCase(DoText(vObject, 'currency')) +
      CS_SGCTRADER_FUTURES_BALANCE_SUFFIX;
    Result.Balance.Free := DoDecimalOr(DoText(vObject, 'available'),
      TsgcTraderDecimal.Zero);
    // ... held by positions and open orders
    Result.Balance.Locked := DoDecimalOr(DoText(vObject, 'position_margin'),
      TsgcTraderDecimal.Zero) + DoDecimalOr(DoText(vObject, 'order_margin'),
      TsgcTraderDecimal.Zero);
    Result.DualMode := DoBool(vObject, 'in_dual_mode');
  finally
    vValue.Free;
  end;
end;

function sgcTraderGateParseUserId(const aBody: string): string;
var
  vValue: TJSONValue;
begin
  Result := '';
  vValue := TJSONObject.ParseJSONValue(aBody);
  try
    if vValue is TJSONObject then
      Result := DoText(TJSONObject(vValue), 'user_id');
  finally
    vValue.Free;
  end;
end;

function sgcTraderGateMapOrder(const aRow: TsgcTraderGateOrderRow;
  const aMarket: TsgcTraderGateMarket; out aOrder: TsgcTraderOrder): Boolean;
var
  vFinal: Boolean;
begin
  aOrder := Default (TsgcTraderOrder);
  // ... an order of the web or the app has no t- text: the venue id
  aOrder.ClientOrderId := sgcTraderGateClientIdOf(aRow.Text);
  if aOrder.ClientOrderId = '' then
    aOrder.ClientOrderId := aRow.OrderId;
  aOrder.ExchangeOrderId := aRow.OrderId;
  aOrder.Symbol := aMarket.Symbol;
  aOrder.Side := aRow.Side;
  if SameText(aRow.OrderType, 'market') then
    aOrder.OrderType := totMarket
  else
    aOrder.OrderType := totLimit;
  if SameText(aRow.Tif, 'ioc') then
    aOrder.TimeInForce := ttfIOC
  else if SameText(aRow.Tif, 'fok') then
    aOrder.TimeInForce := ttfFOK
  else if SameText(aRow.Tif, 'poc') then
    aOrder.TimeInForce := ttfPostOnly
  else
    aOrder.TimeInForce := ttfGTC;
  if aOrder.OrderType = totLimit then
    aOrder.Price := aRow.Price;
  aOrder.Qty := sgcTraderGateBaseQty(aRow.Amount, aMarket);
  aOrder.FilledQty := sgcTraderGateBaseQty(aRow.Filled, aMarket);
  // ... a spot market buy is sized in quote: its base size is what filled
  if not aMarket.Futures and (aOrder.OrderType = totMarket) and
    (aRow.Side = tsBuy) then
    aOrder.Qty := aOrder.FilledQty;
  aOrder.AvgFillPrice := aRow.AvgPrice;
  aOrder.ReduceOnly := aRow.ReduceOnly;
  vFinal := SameText(aRow.Event, 'finish') or SameText(aRow.Status, 'closed') or
    SameText(aRow.Status, 'cancelled') or SameText(aRow.Status, 'finished');
  if vFinal then
  begin
    if SameText(aRow.FinishAs, 'filled') or
      (aRow.Left.IsZero and (aRow.Filled.Sign > 0)) then
      aOrder.Status := tosFilled
    else if SameText(aRow.FinishAs, 'ioc') or SameText(aRow.FinishAs, 'fok') or
      SameText(aRow.FinishAs, 'poc') or SameText(aRow.FinishAs,
      'depth_not_enough') or SameText(aRow.FinishAs, 'small') then
      aOrder.Status := tosExpired
    else if SameText(aRow.FinishAs, 'unified_check_failed') then
    begin
      aOrder.Status := tosRejected;
      aOrder.RejectReason := 'Gate: ' + aRow.FinishAs;
    end
    else
      aOrder.Status := tosCanceled;
  end
  else if aRow.Filled.Sign > 0 then
    aOrder.Status := tosPartiallyFilled
  else
    aOrder.Status := tosNew;
  aOrder.CreateTime := aRow.CreateMs;
  aOrder.UpdateTime := aRow.UpdateMs;
  Result := aOrder.Qty.Sign > 0;
end;

function sgcTraderGateMapFill(const aRow: TsgcTraderGateFillRow;
  const aMarket: TsgcTraderGateMarket; out aFill: TsgcTraderFill): Boolean;
begin
  aFill := Default (TsgcTraderFill);
  aFill.TradeId := aRow.TradeId;
  aFill.ExchangeOrderId := aRow.OrderId;
  aFill.ClientOrderId := sgcTraderGateClientIdOf(aRow.Text);
  if aFill.ClientOrderId = '' then
    aFill.ClientOrderId := aRow.OrderId;
  aFill.Symbol := aMarket.Symbol;
  aFill.Side := aRow.Side;
  aFill.Price := aRow.Price;
  aFill.Qty := sgcTraderGateBaseQty(aRow.Amount, aMarket);
  aFill.Fee := aRow.Fee;
  aFill.FeeAsset := UpperCase(aRow.FeeCurrency);
  aFill.IsMaker := aRow.Maker;
  aFill.Time := aRow.TimeMs;
  Result := aFill.Qty.Sign > 0;
end;

function sgcTraderGateMapPosition(const aRow: TsgcTraderGatePositionRow;
  const aMarket: TsgcTraderGateMarket;
  out aPosition: TsgcTraderPosition): Boolean;
begin
  aPosition := Default (TsgcTraderPosition);
  aPosition.Symbol := aMarket.Symbol;
  aPosition.Qty := sgcTraderGateBaseQty(aRow.Size.Abs, aMarket);
  if aRow.Size.Sign < 0 then
    aPosition.Qty := aPosition.Qty.Negate;
  aPosition.EntryPrice := aRow.EntryPrice;
  aPosition.MarkPrice := aRow.MarkPrice;
  aPosition.LiquidationPrice := aRow.LiquidationPrice;
  aPosition.UnrealizedPnL := aRow.UnrealizedPnL;
  aPosition.Margin := aRow.Margin;
  // ... leverage 0 is cross margin (Position.leverage of the APIv4 model)
  if aRow.Leverage = 0 then
  begin
    aPosition.MarginMode := tmmCross;
    aPosition.Leverage := aRow.CrossLimit;
  end
  else
  begin
    aPosition.MarginMode := tmmIsolated;
    aPosition.Leverage := aRow.Leverage;
  end;
  aPosition.UpdateTime := aRow.UpdateMs;
  Result := (aRow.Mode = '') or SameText(aRow.Mode, 'single');
end;

end.
