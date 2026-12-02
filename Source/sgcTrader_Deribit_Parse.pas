{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Deribit_Parse;

{$I sgcVer.inc}
{ Deribit JSON-RPC v2, public half: pure parse and normalize, no network.
  - Instruments (https://docs.deribit.com/api-reference/market-data/public-get_instruments):
  kind spot (BASE_QUOTE, unified BASE/QUOTE) and kind future with
  settlement_period perpetual, instrument_type linear and settlement_currency
  USDC (BASE_USDC-PERPETUAL, unified BASE/USDC:USDC) are kept; inverse
  ("reversed") instruments, dated futures, options and combos are skipped
  and counted. min_trade_amount is the minimum amount and the amount step;
  amounts stay in the order amount unit (base coin), so ContractSize is 1.
  tick_size is the finest price step; tick_size_steps raise it above a
  price (sgcTraderDeribitPriceTick).
  - Numbers are JSON numbers: the token text is read as an exact decimal,
  exponent forms (1e-08) included, never through Double for prices and
  amounts.
  - Book (https://docs.deribit.com/subscriptions/orderbook/bookinstrument_nameinterval):
  type snapshot then change, levels [action, price, amount] with action new,
  change or delete; change_id and prev_change_id (bspDeribit of
  sgcTrader_OrderBook).
  - Candles: REST public/get_tradingview_chart_data answers column arrays
  (ticks ascending) and status ok or no_data; the chart.trades channel
  sends the bar of the open period.
  - Private (https://docs.deribit.com/subscriptions/user/userorderskindcurrencyraw,
  usertradeskindcurrencyinterval, userportfoliocurrency,
  userchangeskindcurrencyinterval and the private-* method pages): orders
  carry the label as the client order id, order_state open, filled,
  rejected, cancelled, untriggered or triggered, amount and filled_amount in
  the base coin; fills carry fee and fee_currency; positions a signed size
  with direction; balances available_funds (Free) and initial_margin
  (Locked) of one currency. Private messages are rare: they are read with
  the JSON DOM. }

interface

uses
  System.SysUtils, System.Classes,
  // sgc
  sgcTrader_Decimal, sgcTrader_Types, sgcTrader_JSONScan, sgcTrader_OrderBook,
  sgcTrader_Candles;

type
  { a JSON-RPC answer with an "error" object, or no result }
  EsgcTraderDeribitVenue = class(Exception);

  TsgcTraderDeribitTickStep = record
    AbovePrice: TsgcTraderDecimal;
    TickSize: TsgcTraderDecimal;
  end;

  { one instrument of get_instruments with the Deribit only fields }
  TsgcTraderDeribitInstrument = record
    Instrument: TsgcTraderInstrument;
    TickSteps: TArray<TsgcTraderDeribitTickStep>;
    { routed to Coinbase Exchange (is_cbe_routed): no public trade tape }
    CbeRouted: Boolean;
  end;

  TsgcTraderDeribitInstruments = record
    Items: TArray<TsgcTraderDeribitInstrument>;
    Skipped: Integer;
  end;

  { what the adapter keeps per instrument: names and the grids }
  TsgcTraderDeribitMarket = record
    Symbol: string;
    Native: string;
    Kind: TsgcTraderMarketKind;
    PriceStep: TsgcTraderDecimal;
    QtyStep: TsgcTraderDecimal;
    PriceGrid: TsgcTraderJSONScanGrid;
    QtyGrid: TsgcTraderJSONScanGrid;
    TickSteps: TArray<TsgcTraderDeribitTickStep>;
    CbeRouted: Boolean;
    function Init(const aItem: TsgcTraderDeribitInstrument): Boolean;
  end;

  TsgcTraderDeribitMessageKind = (dmkNone, dmkSubscription, dmkHeartbeat,
    dmkTestRequest, dmkResult, dmkError, dmkOther);

  TsgcTraderDeribitChannel = (dchNone, dchBook, dchTrades, dchTicker, dchChart,
    dchOther, dchUserOrders, dchUserTrades, dchPortfolio, dchChanges);

  { top level of one WS message; Instrument and Resolution come from the
    channel name of a subscription notification }
  TsgcTraderDeribitRoute = record
    Kind: TsgcTraderDeribitMessageKind;
    Channel: TsgcTraderDeribitChannel;
    ChannelName: string;
    Instrument: string;
    Resolution: string;
    Id: Int64;
    Error: string;
  end;

  { one book notification; the arrays grow and are reused }
  TsgcTraderDeribitBookUpdate = record
    Bids: TArray<TsgcTraderBookLevel>;
    Asks: TArray<TsgcTraderBookLevel>;
    BidCount: Integer;
    AskCount: Integer;
    ChangeId: Int64;
    PrevChangeId: Int64;
    HasPrev: Boolean;
    Time: Int64;
    IsSnapshot: Boolean;
    procedure Init(aCapacity: Integer);
    { the sequence info of the bspDeribit rule: LastId = Seq = change_id,
      PrevSeq = prev_change_id }
    function SeqInfo: TsgcTraderBookSeqInfo;
  end;

  { one order of a private message or answer; Order.ClientOrderId is the
    label (empty for an order placed without one) and Order.Symbol is empty }
  TsgcTraderDeribitOrderRow = record
    Instrument: string;
    Order: TsgcTraderOrder;
    { order_state untriggered or triggered (a stop order) }
    Trigger: Boolean;
  end;

  TsgcTraderDeribitFillRow = record
    Instrument: string;
    Fill: TsgcTraderFill;
  end;

  TsgcTraderDeribitPositionRow = record
    Instrument: string;
    Position: TsgcTraderPosition;
  end;

  { the answer of a JSON-RPC request: "id" with "result" or "error" }
  TsgcTraderDeribitAnswer = record
    Id: Int64;
    Success: Boolean;
    ErrorCode: Int64;
    Error: string;
    { result.access_token: public/auth and its refresh }
    IsAuth: Boolean;
    { result is a list of channel names: private/subscribe }
    Channels: TArray<string>;
    { result.order (buy, sell, edit) or a result that is an order (cancel) }
    HasOrder: Boolean;
    Order: TsgcTraderDeribitOrderRow;
    Fills: TArray<TsgcTraderDeribitFillRow>;
    { result is a number: cancel_all, cancel_all_by_instrument,
      cancel_by_label }
    HasCount: Boolean;
    Count: Int64;
  end;

const
  { label: up to 64 characters (private-buy) }
  CS_SGCTRADER_DERIBIT_LABEL_LEN = 64;
  { error codes of a cancel of an order that is no longer open or unknown }
  CS_SGCTRADER_DERIBIT_ERR_NOT_OPEN = 11044;
  CS_SGCTRADER_DERIBIT_ERR_NOT_FOUND = 10004;

  { chart resolution of an interval, '' when Deribit has none }
function sgcTraderDeribitResolution(aInterval: TsgcTraderInterval): string;
{ the tick at aPrice: tick_size, or the largest tick_size_steps entry whose
  above_price is below aPrice }
function sgcTraderDeribitPriceTick(const aMarket: TsgcTraderDeribitMarket;
  const aPrice: TsgcTraderDecimal): TsgcTraderDecimal;
{ REST answers; raise EsgcTraderDeribitVenue on an error object }
function sgcTraderDeribitParseInstruments(const aBody, aBrokerId: string)
  : TsgcTraderDeribitInstruments;
function sgcTraderDeribitParseServerTime(const aBody: string): Int64;
{ bars oldest first; a bar is closed when its period ended at aNowMs;
  aNoData: status no_data }
function sgcTraderDeribitParseChart(const aBody: string;
  aIntervalMs, aNowMs: Int64; out aNoData: Boolean): TArray<TsgcTraderCandle>;
{ WS messages }
function sgcTraderDeribitRoute(const aRaw: string;
  out aRoute: TsgcTraderDeribitRoute): Boolean;
function sgcTraderDeribitParseBook(const aRaw: string;
  const aMarket: TsgcTraderDeribitMarket;
  var aBook: TsgcTraderDeribitBookUpdate): Boolean;
{ aSeqs: trade_seq of every trade (per instrument, ascending) }
function sgcTraderDeribitParseTrades(const aRaw: string;
  const aMarket: TsgcTraderDeribitMarket; out aTrades: TArray<TsgcTraderTrade>;
  out aSeqs: TArray<Int64>): Boolean;
{ aTicker keeps the fields a notification leaves null; aHasFunding for a
  perpetual (funding_8h, mark and index price) }
function sgcTraderDeribitParseTicker(const aRaw: string;
  const aMarket: TsgcTraderDeribitMarket; var aTicker: TsgcTraderTicker;
  out aFunding: TsgcTraderFunding; out aHasFunding: Boolean): Boolean;
{ the bar of the open period (Closed False) }
function sgcTraderDeribitParseCandle(const aRaw: string;
  out aCandle: TsgcTraderCandle): Boolean;
{ private WS messages and answers; False when the message is malformed }
function sgcTraderDeribitParseAnswer(const aRaw: string;
  out aAnswer: TsgcTraderDeribitAnswer): Boolean;
function sgcTraderDeribitParseUserOrders(const aRaw: string;
  out aRows: TArray<TsgcTraderDeribitOrderRow>): Boolean;
function sgcTraderDeribitParseUserTrades(const aRaw: string;
  out aRows: TArray<TsgcTraderDeribitFillRow>): Boolean;
function sgcTraderDeribitParsePortfolio(const aRaw: string;
  out aBalance: TsgcTraderBalance): Boolean;
{ the positions of a user.changes notification (sent with a trade) }
function sgcTraderDeribitParseChanges(const aRaw: string;
  out aRows: TArray<TsgcTraderDeribitPositionRow>): Boolean;
{ REST answers, raise EsgcTraderDeribitVenue on an error object: a list of
  orders (get_open_orders_by_currency, get_order_state_by_label) or one
  order (get_order_state), the positions, one account summary }
function sgcTraderDeribitParseRestOrders(const aBody: string)
  : TArray<TsgcTraderDeribitOrderRow>;
function sgcTraderDeribitParseRestPositions(const aBody: string)
  : TArray<TsgcTraderDeribitPositionRow>;
function sgcTraderDeribitParseRestAccount(const aBody: string)
  : TsgcTraderBalance;
{ the method (private/buy or private/sell) and the params of a new order;
  False with aError for an order Deribit or v1.1 does not take }
function sgcTraderDeribitOrderParams(const aOrder: TsgcTraderOrder;
  const aMarket: TsgcTraderDeribitMarket;
  out aMethod, aParams, aError: string): Boolean;
{ the native amend: private/edit by order id, private/edit_by_label with the
  label and the instrument before the order id is known; the amount and the
  price are both sent }
procedure sgcTraderDeribitEditParams(const aOrder: TsgcTraderOrder;
  const aNative: string; const aPrice, aQty: TsgcTraderDecimal;
  out aMethod, aParams: string);
{ the currency of get_order_state_by_label and cancel_by_label: USDC for a
  USDC perpetual, the base coin of a spot pair }
function sgcTraderDeribitLabelCurrency(const aMarket
  : TsgcTraderDeribitMarket): string;
{ the currencies of the account summaries: USDC and both coins of every
  spot pair (BASE_QUOTE) in aNatives, sorted, each once }
function sgcTraderDeribitAccountCurrencies(const aNatives: array of string)
  : TArray<string>;
{ a JSON string literal of aText }
function sgcTraderDeribitQuote(const aText: string): string;

implementation

uses
  System.JSON, System.StrUtils, System.Generics.Collections;

{ TsgcTraderDeribitMarket }

function TsgcTraderDeribitMarket.Init(const aItem
  : TsgcTraderDeribitInstrument): Boolean;
begin
  Symbol := aItem.Instrument.Symbol.ToString;
  Native := aItem.Instrument.NativeSymbol;
  Kind := aItem.Instrument.Kind;
  PriceStep := aItem.Instrument.PriceTick;
  QtyStep := aItem.Instrument.LotStep;
  TickSteps := aItem.TickSteps;
  CbeRouted := aItem.CbeRouted;
  Result := (PriceStep.Sign > 0) and (QtyStep.Sign > 0) and
    PriceGrid.Init(PriceStep) and QtyGrid.Init(QtyStep);
end;

{ TsgcTraderDeribitBookUpdate }

procedure TsgcTraderDeribitBookUpdate.Init(aCapacity: Integer);
begin
  SetLength(Bids, aCapacity);
  SetLength(Asks, aCapacity);
  BidCount := 0;
  AskCount := 0;
  ChangeId := 0;
  PrevChangeId := 0;
  HasPrev := False;
  Time := 0;
  IsSnapshot := False;
end;

function TsgcTraderDeribitBookUpdate.SeqInfo: TsgcTraderBookSeqInfo;
begin
  Result := Default (TsgcTraderBookSeqInfo);
  Result.IsSnapshot := IsSnapshot;
  Result.EventTime := Time;
  Result.Seq := ChangeId;
  Result.LastId := ChangeId;
  Result.PrevSeq := PrevChangeId;
end;

{ names, numbers }

function sgcTraderDeribitResolution(aInterval: TsgcTraderInterval): string;
begin
  case aInterval of
    ti1m:
      Result := '1';
    ti3m:
      Result := '3';
    ti5m:
      Result := '5';
    ti15m:
      Result := '15';
    ti30m:
      Result := '30';
    ti1h:
      Result := '60';
    ti2h:
      Result := '120';
    ti6h:
      Result := '360';
    ti12h:
      Result := '720';
    ti1d:
      Result := '1D';
  else
    Result := '';
  end;
end;

function sgcTraderDeribitPriceTick(const aMarket: TsgcTraderDeribitMarket;
  const aPrice: TsgcTraderDecimal): TsgcTraderDecimal;
var
  i: Integer;
begin
  Result := aMarket.PriceStep;
  for i := 0 to High(aMarket.TickSteps) do
    if (aPrice > aMarket.TickSteps[i].AbovePrice) and
      (aMarket.TickSteps[i].TickSize > Result) then
      Result := aMarket.TickSteps[i].TickSize;
end;

function DoTicks(const aRange: TsgcTraderJSONScanRange;
  const aGrid: TsgcTraderJSONScanGrid; out aValue: Int64): Boolean;
var
  vDecimal: TsgcTraderDecimal;
  vText: string;
begin
  Result := aRange.TryToTicks(aGrid, aValue);
  if Result then
    Exit;
  // ... an exponent form (1e-05) of a JSON number: exact through the decimal
  if not aRange.TryToDecimal(vDecimal) then
    Exit;
  vText := vDecimal.ToString;
  Result := sgcTraderJSONScanToTicks(PChar(vText), Length(vText),
    aGrid, aValue);
end;

{ a number, or null (aValue unchanged) }
function DoNumber(var aScan: TsgcTraderJSONScan; var aValue: Double;
  out aRead: Boolean): Boolean;
var
  vText: TsgcTraderJSONScanRange;
begin
  aRead := False;
  if aScan.ReadNumber(vText) then
  begin
    Result := vText.TryToDouble(aValue);
    aRead := Result;
  end
  else
    Result := aScan.SkipValue;
end;

{ REST: System.JSON, not on a hot path }

function DoText(aObject: TJSONObject; const aName: string): string;
var
  vValue: TJSONValue;
begin
  Result := '';
  vValue := aObject.GetValue(aName);
  if (vValue <> nil) and not(vValue is TJSONNull) and not(vValue is TJSONObject)
    and not(vValue is TJSONArray) then
    Result := vValue.Value;
end;

function DoDecimal(const aText: string; out aValue: TsgcTraderDecimal): Boolean;
begin
  Result := (aText <> '') and TsgcTraderDecimal.TryParse(aText, aValue);
end;

function DoFloat(const aText: string; out aValue: Double): Boolean;
begin
  aValue := 0;
  Result := (aText <> '') and sgcTraderJSONScanToDouble(PChar(aText),
    Length(aText), aValue);
end;

function DoParseRoot(const aBody, aWhat: string): TJSONObject;
var
  vRoot: TJSONValue;
  vError: TJSONValue;
  vMessage: string;
begin
  vRoot := TJSONObject.ParseJSONValue(aBody);
  if not(vRoot is TJSONObject) then
  begin
    vRoot.Free;
    raise EsgcTraderDeribitVenue.Create('Deribit ' + aWhat + ': not JSON');
  end;
  Result := TJSONObject(vRoot);
  vError := Result.GetValue('error');
  if vError is TJSONObject then
  begin
    vMessage := DoText(TJSONObject(vError), 'message') + ' (' +
      DoText(TJSONObject(vError), 'code') + ')';
    Result.Free;
    raise EsgcTraderDeribitVenue.Create('Deribit ' + aWhat + ': ' + vMessage);
  end;
end;

function DoReadTickSteps(aObject: TJSONObject;
  out aSteps: TArray<TsgcTraderDeribitTickStep>): Boolean;
var
  vValue: TJSONValue;
  vArray: TJSONArray;
  vStep: TsgcTraderDeribitTickStep;
  i: Integer;
begin
  aSteps := nil;
  Result := True;
  vValue := aObject.GetValue('tick_size_steps');
  if not(vValue is TJSONArray) then
    Exit;
  vArray := TJSONArray(vValue);
  for i := 0 to vArray.Count - 1 do
  begin
    Result := (vArray.Items[i] is TJSONObject) and
      DoDecimal(DoText(TJSONObject(vArray.Items[i]), 'above_price'),
      vStep.AbovePrice) and DoDecimal(DoText(TJSONObject(vArray.Items[i]),
      'tick_size'), vStep.TickSize) and (vStep.TickSize.Sign > 0);
    if not Result then
      Exit;
    aSteps := aSteps + [vStep];
  end;
end;

function DoMakeInstrument(aObject: TJSONObject; const aBrokerId: string;
  out aItem: TsgcTraderDeribitInstrument): Boolean;
var
  vKind, vState, vName: string;
  vMarketKind: TsgcTraderMarketKind;
  vStatus: TsgcTraderInstrumentStatus;
  vTick, vMin, vMaker, vTaker: TsgcTraderDecimal;
  vLeverage: Double;
begin
  Result := False;
  aItem := Default (TsgcTraderDeribitInstrument);
  vKind := DoText(aObject, 'kind');
  if vKind = 'spot' then
    vMarketKind := tmkSpot
  else if (vKind = 'future') and
    (DoText(aObject, 'settlement_period') = 'perpetual') and
    (DoText(aObject, 'instrument_type') = 'linear') and
    (DoText(aObject, 'settlement_currency') = 'USDC') then
    vMarketKind := tmkLinearPerp
  else
    // ... inverse, dated futures, options and combos are out of v1.1
    Exit;
  vState := DoText(aObject, 'state');
  if vState = 'open' then
    vStatus := tisTrading
  else if (vState = 'halted') or (vState = 'locked') then
    vStatus := tisHalted
  else
    Exit;
  vName := DoText(aObject, 'instrument_name');
  if (vName = '') or (DoText(aObject, 'base_currency') = '') or
    (DoText(aObject, 'quote_currency') = '') then
    Exit;
  if not(DoDecimal(DoText(aObject, 'tick_size'), vTick) and (vTick.Sign > 0) and
    DoDecimal(DoText(aObject, 'min_trade_amount'), vMin) and (vMin.Sign > 0))
  then
    Exit;
  if not DoReadTickSteps(aObject, aItem.TickSteps) then
    Exit;
  aItem.Instrument.BrokerId := aBrokerId;
  aItem.Instrument.Symbol.Base := DoText(aObject, 'base_currency');
  aItem.Instrument.Symbol.Quote := DoText(aObject, 'quote_currency');
  if vMarketKind = tmkLinearPerp then
    aItem.Instrument.Symbol.Settle := DoText(aObject, 'settlement_currency');
  aItem.Instrument.Symbol.Kind := vMarketKind;
  aItem.Instrument.NativeSymbol := vName;
  aItem.Instrument.Kind := vMarketKind;
  aItem.Instrument.PriceTick := vTick;
  aItem.Instrument.LotStep := vMin;
  aItem.Instrument.MinQty := vMin;
  aItem.Instrument.ContractSize := TsgcTraderDecimal.Parse('1');
  if DoDecimal(DoText(aObject, 'maker_commission'), vMaker) then
  begin
    aItem.Instrument.MakerFeeRate := vMaker;
    DoFloat(vMaker.ToString, aItem.Instrument.MakerFee);
  end;
  if DoDecimal(DoText(aObject, 'taker_commission'), vTaker) then
  begin
    aItem.Instrument.TakerFeeRate := vTaker;
    DoFloat(vTaker.ToString, aItem.Instrument.TakerFee);
  end;
  aItem.Instrument.FeesDefault := True;
  aItem.Instrument.MaxLeverage := 1;
  // ... spot margin is out of v1.1: spot keeps leverage 1
  if (vMarketKind = tmkLinearPerp) and DoFloat(DoText(aObject, 'max_leverage'),
    vLeverage) and (vLeverage >= 1) then
    aItem.Instrument.MaxLeverage := Trunc(vLeverage);
  aItem.Instrument.Status := vStatus;
  aItem.CbeRouted := SameText(DoText(aObject, 'is_cbe_routed'), 'true');
  Result := True;
end;

function sgcTraderDeribitParseInstruments(const aBody, aBrokerId: string)
  : TsgcTraderDeribitInstruments;
var
  vRoot: TJSONObject;
  vResult: TJSONValue;
  vArray: TJSONArray;
  vItem: TsgcTraderDeribitInstrument;
  i: Integer;
begin
  Result := Default (TsgcTraderDeribitInstruments);
  vRoot := DoParseRoot(aBody, 'get_instruments');
  try
    vResult := vRoot.GetValue('result');
    if not(vResult is TJSONArray) then
      raise EsgcTraderDeribitVenue.Create('Deribit get_instruments: no result');
    vArray := TJSONArray(vResult);
    for i := 0 to vArray.Count - 1 do
      if (vArray.Items[i] is TJSONObject) and
        DoMakeInstrument(TJSONObject(vArray.Items[i]), aBrokerId, vItem) then
        Result.Items := Result.Items + [vItem]
      else
        Inc(Result.Skipped);
  finally
    vRoot.Free;
  end;
end;

function sgcTraderDeribitParseServerTime(const aBody: string): Int64;
var
  vRoot: TJSONObject;
  vResult: TJSONValue;
begin
  vRoot := DoParseRoot(aBody, 'get_time');
  try
    vResult := vRoot.GetValue('result');
    if (vResult = nil) or not TryStrToInt64(vResult.Value, Result) then
      raise EsgcTraderDeribitVenue.Create('Deribit get_time: no result');
  finally
    vRoot.Free;
  end;
end;

function sgcTraderDeribitParseChart(const aBody: string;
  aIntervalMs, aNowMs: Int64; out aNoData: Boolean): TArray<TsgcTraderCandle>;
const
  CNames: array [0 .. 5] of string = ('ticks', 'open', 'high', 'low', 'close',
    'volume');
var
  vRoot: TJSONObject;
  vResult: TJSONValue;
  vColumns: array [0 .. 5] of TJSONArray;
  vCandle: TsgcTraderCandle;
  vValue: TJSONValue;
  i, j: Integer;
begin
  Result := nil;
  aNoData := False;
  vRoot := DoParseRoot(aBody, 'get_tradingview_chart_data');
  try
    vResult := vRoot.GetValue('result');
    if not(vResult is TJSONObject) then
      raise EsgcTraderDeribitVenue.Create
        ('Deribit get_tradingview_chart_data: no result');
    if DoText(TJSONObject(vResult), 'status') = 'no_data' then
    begin
      aNoData := True;
      Exit;
    end;
    for j := 0 to High(CNames) do
    begin
      vValue := TJSONObject(vResult).GetValue(CNames[j]);
      if not(vValue is TJSONArray) then
        raise EsgcTraderDeribitVenue.Create
          ('Deribit get_tradingview_chart_data: no ' + CNames[j]);
      vColumns[j] := TJSONArray(vValue);
      if vColumns[j].Count <> vColumns[0].Count then
        raise EsgcTraderDeribitVenue.Create
          ('Deribit get_tradingview_chart_data: columns of different length');
    end;
    SetLength(Result, vColumns[0].Count);
    for i := 0 to vColumns[0].Count - 1 do
    begin
      vCandle := Default (TsgcTraderCandle);
      if not(TryStrToInt64(vColumns[0].Items[i].Value, vCandle.OpenTime) and
        DoFloat(vColumns[1].Items[i].Value, vCandle.Open) and
        DoFloat(vColumns[2].Items[i].Value, vCandle.High) and
        DoFloat(vColumns[3].Items[i].Value, vCandle.Low) and
        DoFloat(vColumns[4].Items[i].Value, vCandle.Close) and
        DoFloat(vColumns[5].Items[i].Value, vCandle.Volume)) then
        raise EsgcTraderDeribitVenue.Create
          ('Deribit get_tradingview_chart_data: bad bar');
      vCandle.Closed := vCandle.OpenTime + aIntervalMs <= aNowMs;
      Result[i] := vCandle;
    end;
  finally
    vRoot.Free;
  end;
end;

{ WS: the scanner, no DOM per message }

procedure DoDecodeChannel(var aRoute: TsgcTraderDeribitRoute);
const
  CChart = 'chart.trades.';
var
  vPrefix, vRest: string;
  vDot: Integer;
begin
  aRoute.Channel := dchOther;
  // ... private channels: user.orders.(kind).(currency).raw,
  // ... user.trades.(kind).(currency).raw, user.portfolio.(currency),
  // ... user.changes.(kind).(currency).raw
  if StartsStr('user.orders.', aRoute.ChannelName) then
  begin
    aRoute.Channel := dchUserOrders;
    Exit;
  end;
  if StartsStr('user.trades.', aRoute.ChannelName) then
  begin
    aRoute.Channel := dchUserTrades;
    Exit;
  end;
  if StartsStr('user.portfolio.', aRoute.ChannelName) then
  begin
    aRoute.Channel := dchPortfolio;
    Exit;
  end;
  if StartsStr('user.changes.', aRoute.ChannelName) then
  begin
    aRoute.Channel := dchChanges;
    Exit;
  end;
  if StartsStr(CChart, aRoute.ChannelName) then
  begin
    vRest := Copy(aRoute.ChannelName, Length(CChart) + 1, MaxInt);
    vDot := LastDelimiter('.', vRest);
    if vDot <= 1 then
      Exit;
    aRoute.Instrument := Copy(vRest, 1, vDot - 1);
    aRoute.Resolution := Copy(vRest, vDot + 1, MaxInt);
    aRoute.Channel := dchChart;
    Exit;
  end;
  vDot := Pos('.', aRoute.ChannelName);
  if vDot <= 1 then
    Exit;
  vPrefix := Copy(aRoute.ChannelName, 1, vDot - 1);
  vRest := Copy(aRoute.ChannelName, vDot + 1, MaxInt);
  vDot := LastDelimiter('.', vRest);
  if vDot <= 1 then
    Exit;
  aRoute.Instrument := Copy(vRest, 1, vDot - 1);
  // ... book.(name).(group).(depth).(interval) is the grouped book
  if Pos('.', aRoute.Instrument) > 0 then
    Exit;
  if vPrefix = 'book' then
    aRoute.Channel := dchBook
  else if vPrefix = 'trades' then
    aRoute.Channel := dchTrades
  else if vPrefix = 'ticker' then
    aRoute.Channel := dchTicker;
end;

function DoReadError(var aScan: TsgcTraderJSONScan; out aText: string): Boolean;
var
  vFirst: Boolean;
  vKey, vText: TsgcTraderJSONScanRange;
  vMessage, vCode: string;
begin
  Result := False;
  aText := '';
  vMessage := '';
  vCode := '';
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
    if vKey.Match('message') then
    begin
      if not aScan.ReadText(vText) then
        Exit;
      vMessage := vText.ToString;
    end
    else if vKey.Match('code') then
    begin
      if not aScan.ReadText(vText) then
        Exit;
      vCode := vText.ToString;
    end
    else if not aScan.SkipValue then
      Exit;
  until False;
  aText := vMessage + ' (' + vCode + ')';
  Result := True;
end;

function DoReadParams(var aScan: TsgcTraderJSONScan;
  var aRoute: TsgcTraderDeribitRoute; out aType: string): Boolean;
var
  vFirst: Boolean;
  vKey, vText: TsgcTraderJSONScanRange;
begin
  Result := False;
  aType := '';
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
    if vKey.Match('channel') then
    begin
      if not aScan.ReadString(vText) then
        Exit;
      aRoute.ChannelName := vText.ToString;
    end
    else if vKey.Match('type') then
    begin
      if not aScan.ReadString(vText) then
        Exit;
      aType := vText.ToString;
    end
    else if not aScan.SkipValue then
      Exit;
  until False;
  Result := True;
end;

function sgcTraderDeribitRoute(const aRaw: string;
  out aRoute: TsgcTraderDeribitRoute): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vFirst, vHasResult, vHasError: Boolean;
  vKey, vText: TsgcTraderJSONScanRange;
  vMethod, vType: string;
begin
  Result := False;
  aRoute := Default (TsgcTraderDeribitRoute);
  vMethod := '';
  vType := '';
  vHasResult := False;
  vHasError := False;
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
    if vKey.Match('method') then
    begin
      if not vScan.ReadString(vText) then
        Exit;
      vMethod := vText.ToString;
    end
    else if vKey.Match('id') then
    begin
      if not vScan.ReadInt64(aRoute.Id) and not vScan.SkipValue then
        Exit;
    end
    else if vKey.Match('result') then
    begin
      vHasResult := True;
      if not vScan.SkipValue then
        Exit;
    end
    else if vKey.Match('error') then
    begin
      vHasError := True;
      if not DoReadError(vScan, aRoute.Error) then
        Exit;
    end
    else if vKey.Match('params') then
    begin
      if not DoReadParams(vScan, aRoute, vType) then
        Exit;
    end
    else if not vScan.SkipValue then
      Exit;
  until False;
  if vMethod = 'subscription' then
  begin
    aRoute.Kind := dmkSubscription;
    DoDecodeChannel(aRoute);
  end
  else if vMethod = 'heartbeat' then
  begin
    if vType = 'test_request' then
      aRoute.Kind := dmkTestRequest
    else
      aRoute.Kind := dmkHeartbeat;
  end
  else if vHasError then
    aRoute.Kind := dmkError
  else if vHasResult then
    aRoute.Kind := dmkResult
  else
    aRoute.Kind := dmkOther;
  Result := True;
end;

{ positions aScan at the value of params.data }
function DoEnterData(var aScan: TsgcTraderJSONScan): Boolean;
var
  vFirst, vInner: Boolean;
  vKey: TsgcTraderJSONScanRange;
begin
  Result := False;
  if not aScan.BeginObject then
    Exit;
  vFirst := True;
  repeat
    if aScan.NextMember(vFirst, vKey) <> jssItem then
      Exit;
    if vKey.Match('params') then
    begin
      if not aScan.BeginObject then
        Exit;
      vInner := True;
      repeat
        if aScan.NextMember(vInner, vKey) <> jssItem then
          Exit;
        if vKey.Match('data') then
          Exit(True);
        if not aScan.SkipValue then
          Exit;
      until False;
    end
    else if not aScan.SkipValue then
      Exit;
  until False;
end;

function DoReadLevels(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderDeribitMarket;
  var aLevels: TArray<TsgcTraderBookLevel>; var aCount: Integer): Boolean;
var
  vFirst, vInner, vDelete: Boolean;
  vText: TsgcTraderJSONScanRange;
  vQty: Int64;
begin
  Result := False;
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
    if aCount >= Length(aLevels) then
      SetLength(aLevels, 2 * aCount + 16);
    // ... [action, price, amount]
    if not aScan.BeginArray then
      Exit;
    vInner := True;
    if (aScan.NextElement(vInner) <> jssItem) or not aScan.ReadString(vText)
    then
      Exit;
    vDelete := vText.Match('delete');
    if not(vDelete or vText.Match('new') or vText.Match('change')) then
      Exit;
    if (aScan.NextElement(vInner) <> jssItem) or
      not(aScan.ReadNumber(vText) and DoTicks(vText, aMarket.PriceGrid,
      aLevels[aCount].PriceTicks)) then
      Exit;
    if (aScan.NextElement(vInner) <> jssItem) or
      not(aScan.ReadNumber(vText) and DoTicks(vText, aMarket.QtyGrid, vQty))
    then
      Exit;
    if vDelete then
      vQty := 0;
    aLevels[aCount].QtyLots := vQty;
    if aScan.NextElement(vInner) <> jssEnd then
      Exit;
    Inc(aCount);
  until False;
  Result := True;
end;

function sgcTraderDeribitParseBook(const aRaw: string;
  const aMarket: TsgcTraderDeribitMarket;
  var aBook: TsgcTraderDeribitBookUpdate): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vFirst, vOK, vHasId: Boolean;
  vKey, vText: TsgcTraderJSONScanRange;
begin
  Result := False;
  aBook.BidCount := 0;
  aBook.AskCount := 0;
  aBook.ChangeId := 0;
  aBook.PrevChangeId := 0;
  aBook.HasPrev := False;
  aBook.Time := 0;
  aBook.IsSnapshot := False;
  vHasId := False;
  vScan.Init(aRaw);
  if not(DoEnterData(vScan) and vScan.BeginObject) then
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
      vOK := vScan.ReadString(vText);
      aBook.IsSnapshot := vOK and vText.Match('snapshot');
    end
    else if vKey.Match('timestamp') then
      vOK := vScan.ReadInt64(aBook.Time)
    else if vKey.Match('instrument_name') then
      vOK := vScan.ReadString(vText) and vText.Match(aMarket.Native)
    else if vKey.Match('change_id') then
    begin
      vOK := vScan.ReadInt64(aBook.ChangeId);
      vHasId := vOK;
    end
    else if vKey.Match('prev_change_id') then
    begin
      vOK := vScan.ReadInt64(aBook.PrevChangeId);
      aBook.HasPrev := vOK;
    end
    else if vKey.Match('bids') then
      vOK := DoReadLevels(vScan, aMarket, aBook.Bids, aBook.BidCount)
    else if vKey.Match('asks') then
      vOK := DoReadLevels(vScan, aMarket, aBook.Asks, aBook.AskCount)
    else
      vOK := vScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  // ... every message but the first (the snapshot) has prev_change_id
  Result := vHasId and (aBook.IsSnapshot or aBook.HasPrev);
end;

function DoReadTrade(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderDeribitMarket; out aTrade: TsgcTraderTrade;
  out aSeq: Int64): Boolean;
var
  vFirst, vOK, vPrice, vQty, vSide, vSeq: Boolean;
  vKey, vText: TsgcTraderJSONScanRange;
begin
  Result := False;
  aTrade := Default (TsgcTraderTrade);
  aTrade.Symbol := aMarket.Symbol;
  aSeq := 0;
  vPrice := False;
  vQty := False;
  vSide := False;
  vSeq := False;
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
    if vKey.Match('trade_seq') then
    begin
      vOK := aScan.ReadInt64(aSeq);
      vSeq := vOK;
    end
    else if vKey.Match('trade_id') then
    begin
      vOK := aScan.ReadText(vText);
      if vOK then
        aTrade.TradeId := vText.ToString;
    end
    else if vKey.Match('timestamp') then
      vOK := aScan.ReadInt64(aTrade.Time)
    else if vKey.Match('price') then
    begin
      vOK := aScan.ReadNumber(vText) and vText.TryToDecimal(aTrade.Price);
      vPrice := vOK;
    end
    else if vKey.Match('amount') then
    begin
      vOK := aScan.ReadNumber(vText) and vText.TryToDecimal(aTrade.Qty);
      vQty := vOK;
    end
    else if vKey.Match('direction') then
    begin
      vOK := aScan.ReadString(vText);
      if vOK then
      begin
        vSide := True;
        if vText.Match('buy') then
          aTrade.Side := tsBuy
        else if vText.Match('sell') then
          aTrade.Side := tsSell
        else
          vSide := False;
      end;
    end
    else if vKey.Match('instrument_name') then
      vOK := aScan.ReadString(vText) and vText.Match(aMarket.Native)
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := vPrice and vQty and vSide and vSeq and (aTrade.TradeId <> '');
end;

function sgcTraderDeribitParseTrades(const aRaw: string;
  const aMarket: TsgcTraderDeribitMarket; out aTrades: TArray<TsgcTraderTrade>;
  out aSeqs: TArray<Int64>): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vFirst: Boolean;
  vTrade: TsgcTraderTrade;
  vSeq: Int64;
begin
  Result := False;
  aTrades := nil;
  aSeqs := nil;
  vScan.Init(aRaw);
  if not(DoEnterData(vScan) and vScan.BeginArray) then
    Exit;
  vFirst := True;
  repeat
    case vScan.NextElement(vFirst) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if not DoReadTrade(vScan, aMarket, vTrade, vSeq) then
      Exit;
    aTrades := aTrades + [vTrade];
    aSeqs := aSeqs + [vSeq];
  until False;
  Result := True;
end;

function DoReadStats(var aScan: TsgcTraderJSONScan;
  var aTicker: TsgcTraderTicker): Boolean;
var
  vFirst, vRead: Boolean;
  vKey: TsgcTraderJSONScanRange;
  vNotional, vUsd: Double;
  vHasNotional, vHasUsd: Boolean;
begin
  Result := False;
  vNotional := 0;
  vUsd := 0;
  vHasNotional := False;
  vHasUsd := False;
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
    if vKey.Match('high') then
      Result := DoNumber(aScan, aTicker.High24h, vRead)
    else if vKey.Match('low') then
      Result := DoNumber(aScan, aTicker.Low24h, vRead)
    else if vKey.Match('price_change') then
      Result := DoNumber(aScan, aTicker.Change24hPct, vRead)
    else if vKey.Match('volume') then
      Result := DoNumber(aScan, aTicker.Volume24h, vRead)
    else if vKey.Match('volume_notional') then
      Result := DoNumber(aScan, vNotional, vHasNotional)
    else if vKey.Match('volume_usd') then
      Result := DoNumber(aScan, vUsd, vHasUsd)
    else
      Result := aScan.SkipValue;
    if not Result then
      Exit;
  until False;
  // ... the quote volume: notional (quote currency), else the USD volume
  if vHasNotional then
    aTicker.QuoteVolume24h := vNotional
  else if vHasUsd then
    aTicker.QuoteVolume24h := vUsd;
  Result := True;
end;

function sgcTraderDeribitParseTicker(const aRaw: string;
  const aMarket: TsgcTraderDeribitMarket; var aTicker: TsgcTraderTicker;
  out aFunding: TsgcTraderFunding; out aHasFunding: Boolean): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vFirst, vOK, vRead, vFunding8h: Boolean;
  vKey, vText: TsgcTraderJSONScanRange;
begin
  Result := False;
  aFunding := Default (TsgcTraderFunding);
  aFunding.Symbol := aMarket.Symbol;
  aHasFunding := False;
  vFunding8h := False;
  aTicker.Symbol := aMarket.Symbol;
  vScan.Init(aRaw);
  if not(DoEnterData(vScan) and vScan.BeginObject) then
    Exit;
  vFirst := True;
  repeat
    case vScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Match('best_bid_price') then
      vOK := DoNumber(vScan, aTicker.Bid, vRead)
    else if vKey.Match('best_ask_price') then
      vOK := DoNumber(vScan, aTicker.Ask, vRead)
    else if vKey.Match('best_bid_amount') then
      vOK := DoNumber(vScan, aTicker.BidQty, vRead)
    else if vKey.Match('best_ask_amount') then
      vOK := DoNumber(vScan, aTicker.AskQty, vRead)
    else if vKey.Match('last_price') then
      vOK := DoNumber(vScan, aTicker.Last, vRead)
    else if vKey.Match('mark_price') then
      vOK := DoNumber(vScan, aFunding.MarkPrice, vRead)
    else if vKey.Match('index_price') then
      vOK := DoNumber(vScan, aFunding.IndexPrice, vRead)
    else if vKey.Match('funding_8h') then
      vOK := DoNumber(vScan, aFunding.Rate, vFunding8h)
    else if vKey.Match('timestamp') then
      vOK := vScan.ReadInt64(aTicker.Time)
    else if vKey.Match('stats') then
      vOK := DoReadStats(vScan, aTicker)
    else if vKey.Match('instrument_name') then
      vOK := vScan.ReadString(vText) and vText.Match(aMarket.Native)
    else
      vOK := vScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  // ... funding is continuous on Deribit: no next funding time
  aHasFunding := (aMarket.Kind = tmkLinearPerp) and vFunding8h;
  Result := True;
end;

function sgcTraderDeribitParseCandle(const aRaw: string;
  out aCandle: TsgcTraderCandle): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vFirst, vOK, vRead, vTick: Boolean;
  vKey: TsgcTraderJSONScanRange;
begin
  Result := False;
  aCandle := Default (TsgcTraderCandle);
  vTick := False;
  vScan.Init(aRaw);
  if not(DoEnterData(vScan) and vScan.BeginObject) then
    Exit;
  vFirst := True;
  repeat
    case vScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Match('tick') then
    begin
      vOK := vScan.ReadInt64(aCandle.OpenTime);
      vTick := vOK;
    end
    else if vKey.Match('open') then
      vOK := DoNumber(vScan, aCandle.Open, vRead)
    else if vKey.Match('high') then
      vOK := DoNumber(vScan, aCandle.High, vRead)
    else if vKey.Match('low') then
      vOK := DoNumber(vScan, aCandle.Low, vRead)
    else if vKey.Match('close') then
      vOK := DoNumber(vScan, aCandle.Close, vRead)
    else if vKey.Match('volume') then
      vOK := DoNumber(vScan, aCandle.Volume, vRead)
    else
      vOK := vScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  aCandle.Closed := False;
  Result := vTick;
end;

{ --- private half --- }

function DoNum(aObject: TJSONObject; const aName: string): TsgcTraderDecimal;
var
  vText: string;
begin
  vText := DoText(aObject, aName);
  // ... "market_price" of a market stop or null: zero
  if (vText = '') or not sgcTraderJSONScanToDecimal(PChar(vText), Length(vText),
    Result) then
    Result := Default (TsgcTraderDecimal);
end;

function DoOrderRow(aObject: TJSONObject;
  out aRow: TsgcTraderDeribitOrderRow): Boolean;
var
  vText: string;
begin
  aRow := Default (TsgcTraderDeribitOrderRow);
  aRow.Instrument := DoText(aObject, 'instrument_name');
  aRow.Order.ExchangeOrderId := DoText(aObject, 'order_id');
  Result := (aRow.Instrument <> '') and (aRow.Order.ExchangeOrderId <> '');
  if not Result then
    Exit;
  aRow.Order.ClientOrderId := DoText(aObject, 'label');
  if DoText(aObject, 'direction') = 'sell' then
    aRow.Order.Side := tsSell
  else
    aRow.Order.Side := tsBuy;
  vText := DoText(aObject, 'order_type');
  if vText = 'market' then
    aRow.Order.OrderType := totMarket
  else if vText = 'stop_market' then
    aRow.Order.OrderType := totStopMarket
  else if vText = 'stop_limit' then
    aRow.Order.OrderType := totStopLimit
  else if vText = 'take_market' then
    aRow.Order.OrderType := totTakeProfitMarket
  else if vText = 'take_limit' then
    aRow.Order.OrderType := totTakeProfitLimit
  else
    aRow.Order.OrderType := totLimit;
  vText := DoText(aObject, 'time_in_force');
  if DoText(aObject, 'post_only') = 'true' then
    aRow.Order.TimeInForce := ttfPostOnly
  else if vText = 'immediate_or_cancel' then
    aRow.Order.TimeInForce := ttfIOC
  else if vText = 'fill_or_kill' then
    aRow.Order.TimeInForce := ttfFOK
  else
    aRow.Order.TimeInForce := ttfGTC;
  aRow.Order.Price := DoNum(aObject, 'price');
  aRow.Order.StopPrice := DoNum(aObject, 'trigger_price');
  aRow.Order.Qty := DoNum(aObject, 'amount');
  aRow.Order.FilledQty := DoNum(aObject, 'filled_amount');
  aRow.Order.AvgFillPrice := DoNum(aObject, 'average_price');
  // ... reduce_only is absent for spot
  aRow.Order.ReduceOnly := DoText(aObject, 'reduce_only') = 'true';
  aRow.Order.CreateTime :=
    StrToInt64Def(DoText(aObject, 'creation_timestamp'), 0);
  aRow.Order.UpdateTime :=
    StrToInt64Def(DoText(aObject, 'last_update_timestamp'), 0);
  vText := DoText(aObject, 'order_state');
  aRow.Trigger := (vText = 'untriggered') or (vText = 'triggered');
  if vText = 'filled' then
    aRow.Order.Status := tosFilled
  else if vText = 'cancelled' then
    aRow.Order.Status := tosCanceled
  else if vText = 'rejected' then
  begin
    aRow.Order.Status := tosRejected;
    aRow.Order.RejectReason := DoText(aObject, 'reject_reason');
  end
  else if aRow.Order.FilledQty.Sign > 0 then
    aRow.Order.Status := tosPartiallyFilled
  else
    aRow.Order.Status := tosNew;
end;

function DoFillRow(aObject: TJSONObject;
  out aRow: TsgcTraderDeribitFillRow): Boolean;
begin
  aRow := Default (TsgcTraderDeribitFillRow);
  aRow.Instrument := DoText(aObject, 'instrument_name');
  aRow.Fill.TradeId := DoText(aObject, 'trade_id');
  aRow.Fill.ExchangeOrderId := DoText(aObject, 'order_id');
  aRow.Fill.ClientOrderId := DoText(aObject, 'label');
  if DoText(aObject, 'direction') = 'sell' then
    aRow.Fill.Side := tsSell
  else
    aRow.Fill.Side := tsBuy;
  aRow.Fill.Price := DoNum(aObject, 'price');
  aRow.Fill.Qty := DoNum(aObject, 'amount');
  aRow.Fill.Fee := DoNum(aObject, 'fee');
  aRow.Fill.FeeAsset := DoText(aObject, 'fee_currency');
  aRow.Fill.IsMaker := DoText(aObject, 'liquidity') = 'M';
  aRow.Fill.Time := StrToInt64Def(DoText(aObject, 'timestamp'), 0);
  Result := (aRow.Instrument <> '') and (aRow.Fill.TradeId <> '') and
    (aRow.Fill.Qty.Sign > 0);
end;

function DoPositionRow(aObject: TJSONObject;
  out aRow: TsgcTraderDeribitPositionRow): Boolean;
var
  vSize, vDirection: string;
  vLeverage: Double;
begin
  aRow := Default (TsgcTraderDeribitPositionRow);
  aRow.Instrument := DoText(aObject, 'instrument_name');
  Result := aRow.Instrument <> '';
  if not Result then
    Exit;
  vSize := DoText(aObject, 'size');
  vDirection := DoText(aObject, 'direction');
  // ... the size of a short is negative; a positive one is signed here
  if (vDirection = 'sell') and (vSize <> '') and (vSize[1] <> '-') then
    vSize := '-' + vSize;
  if (vDirection = 'zero') or (vSize = '') or not sgcTraderJSONScanToDecimal
    (PChar(vSize), Length(vSize), aRow.Position.Qty) then
    aRow.Position.Qty := Default (TsgcTraderDecimal);
  aRow.Position.EntryPrice := DoNum(aObject, 'average_price');
  aRow.Position.MarkPrice := DoNum(aObject, 'mark_price');
  aRow.Position.LiquidationPrice :=
    DoNum(aObject, 'estimated_liquidation_price');
  DoFloat(DoText(aObject, 'floating_profit_loss'), aRow.Position.UnrealizedPnL);
  DoFloat(DoText(aObject, 'initial_margin'), aRow.Position.Margin);
  if DoFloat(DoText(aObject, 'leverage'), vLeverage) then
    aRow.Position.Leverage := Round(vLeverage);
  // ... one account margin model, no isolated margin per instrument
  aRow.Position.MarginMode := tmmCross;
end;

function DoBalance(aObject: TJSONObject;
  out aBalance: TsgcTraderBalance): Boolean;
begin
  aBalance := Default (TsgcTraderBalance);
  aBalance.Asset := DoText(aObject, 'currency');
  aBalance.Free := DoNum(aObject, 'available_funds');
  aBalance.Locked := DoNum(aObject, 'initial_margin');
  Result := aBalance.Asset <> '';
end;

{ params.data of a subscription notification; aRoot owns it }
function DoData(const aRaw: string; out aRoot: TJSONValue): TJSONValue;
var
  vParams: TJSONValue;
begin
  Result := nil;
  aRoot := TJSONObject.ParseJSONValue(aRaw);
  if not(aRoot is TJSONObject) then
    Exit;
  vParams := TJSONObject(aRoot).GetValue('params');
  if vParams is TJSONObject then
    Result := TJSONObject(vParams).GetValue('data');
end;

function sgcTraderDeribitParseAnswer(const aRaw: string;
  out aAnswer: TsgcTraderDeribitAnswer): Boolean;
var
  vRoot, vValue, vData: TJSONValue;
  vObject: TJSONObject;
  vArray: TJSONArray;
  vFill: TsgcTraderDeribitFillRow;
  i: Integer;
begin
  Result := False;
  aAnswer := Default (TsgcTraderDeribitAnswer);
  vRoot := TJSONObject.ParseJSONValue(aRaw);
  try
    if not(vRoot is TJSONObject) then
      Exit;
    vObject := TJSONObject(vRoot);
    aAnswer.Id := StrToInt64Def(DoText(vObject, 'id'), 0);
    vValue := vObject.GetValue('error');
    if vValue is TJSONObject then
    begin
      aAnswer.ErrorCode := StrToInt64Def(DoText(TJSONObject(vValue),
        'code'), 0);
      aAnswer.Error := DoText(TJSONObject(vValue), 'message');
      vData := TJSONObject(vValue).GetValue('data');
      if (vData is TJSONObject) and (DoText(TJSONObject(vData), 'reason') <> '')
      then
        aAnswer.Error := aAnswer.Error + ', ' + DoText(TJSONObject(vData),
          'reason');
      aAnswer.Error := aAnswer.Error + ' (' + IntToStr(aAnswer.ErrorCode) + ')';
      Result := True;
      Exit;
    end;
    vValue := vObject.GetValue('result');
    if vValue = nil then
      Exit;
    aAnswer.Success := True;
    Result := True;
    if vValue is TJSONArray then
    begin
      vArray := TJSONArray(vValue);
      for i := 0 to vArray.Count - 1 do
        if (vArray.Items[i] is TJSONString) and
          not(vArray.Items[i] is TJSONNumber) then
          aAnswer.Channels := aAnswer.Channels + [vArray.Items[i].Value];
    end
    else if vValue is TJSONObject then
    begin
      vObject := TJSONObject(vValue);
      if vObject.GetValue('access_token') <> nil then
        aAnswer.IsAuth := True
      else if vObject.GetValue('order') is TJSONObject then
      begin
        aAnswer.HasOrder := DoOrderRow(TJSONObject(vObject.GetValue('order')),
          aAnswer.Order);
        vData := vObject.GetValue('trades');
        if vData is TJSONArray then
          for i := 0 to TJSONArray(vData).Count - 1 do
            if (TJSONArray(vData).Items[i] is TJSONObject) and
              DoFillRow(TJSONObject(TJSONArray(vData).Items[i]), vFill) then
              aAnswer.Fills := aAnswer.Fills + [vFill];
      end
      else
        aAnswer.HasOrder := DoOrderRow(vObject, aAnswer.Order);
    end
    else if vValue is TJSONNumber then
    begin
      aAnswer.HasCount := True;
      aAnswer.Count := StrToInt64Def(vValue.Value, 0);
    end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderDeribitParseUserOrders(const aRaw: string;
  out aRows: TArray<TsgcTraderDeribitOrderRow>): Boolean;
var
  vRoot, vData: TJSONValue;
  vRow: TsgcTraderDeribitOrderRow;
  i: Integer;
begin
  aRows := nil;
  vData := DoData(aRaw, vRoot);
  try
    Result := (vData is TJSONObject) or (vData is TJSONArray);
    if vData is TJSONObject then
    begin
      if DoOrderRow(TJSONObject(vData), vRow) then
        aRows := [vRow];
    end
    else if vData is TJSONArray then
      for i := 0 to TJSONArray(vData).Count - 1 do
        if (TJSONArray(vData).Items[i] is TJSONObject) and
          DoOrderRow(TJSONObject(TJSONArray(vData).Items[i]), vRow) then
          aRows := aRows + [vRow];
  finally
    vRoot.Free;
  end;
end;

function DoFillRows(aValue: TJSONValue): TArray<TsgcTraderDeribitFillRow>;
var
  vRow: TsgcTraderDeribitFillRow;
  i: Integer;
begin
  Result := nil;
  if aValue is TJSONObject then
  begin
    if DoFillRow(TJSONObject(aValue), vRow) then
      Result := [vRow];
  end
  else if aValue is TJSONArray then
    for i := 0 to TJSONArray(aValue).Count - 1 do
      if (TJSONArray(aValue).Items[i] is TJSONObject) and
        DoFillRow(TJSONObject(TJSONArray(aValue).Items[i]), vRow) then
        Result := Result + [vRow];
end;

function sgcTraderDeribitParseUserTrades(const aRaw: string;
  out aRows: TArray<TsgcTraderDeribitFillRow>): Boolean;
var
  vRoot, vData: TJSONValue;
begin
  vData := DoData(aRaw, vRoot);
  try
    Result := (vData is TJSONObject) or (vData is TJSONArray);
    aRows := DoFillRows(vData);
  finally
    vRoot.Free;
  end;
end;

function sgcTraderDeribitParsePortfolio(const aRaw: string;
  out aBalance: TsgcTraderBalance): Boolean;
var
  vRoot, vData: TJSONValue;
begin
  aBalance := Default (TsgcTraderBalance);
  vData := DoData(aRaw, vRoot);
  try
    Result := (vData is TJSONObject) and DoBalance(TJSONObject(vData),
      aBalance);
  finally
    vRoot.Free;
  end;
end;

function DoPositionRows(aValue: TJSONValue)
  : TArray<TsgcTraderDeribitPositionRow>;
var
  vRow: TsgcTraderDeribitPositionRow;
  i: Integer;
begin
  Result := nil;
  if aValue is TJSONArray then
    for i := 0 to TJSONArray(aValue).Count - 1 do
      if (TJSONArray(aValue).Items[i] is TJSONObject) and
        DoPositionRow(TJSONObject(TJSONArray(aValue).Items[i]), vRow) then
        Result := Result + [vRow];
end;

function sgcTraderDeribitParseChanges(const aRaw: string;
  out aRows: TArray<TsgcTraderDeribitPositionRow>): Boolean;
var
  vRoot, vData: TJSONValue;
begin
  aRows := nil;
  vData := DoData(aRaw, vRoot);
  try
    Result := vData is TJSONObject;
    if Result then
      aRows := DoPositionRows(TJSONObject(vData).GetValue('positions'));
  finally
    vRoot.Free;
  end;
end;

function sgcTraderDeribitParseRestOrders(const aBody: string)
  : TArray<TsgcTraderDeribitOrderRow>;
var
  vRoot: TJSONObject;
  vResult: TJSONValue;
  vRow: TsgcTraderDeribitOrderRow;
  i: Integer;
begin
  Result := nil;
  vRoot := DoParseRoot(aBody, 'orders');
  try
    vResult := vRoot.GetValue('result');
    if vResult is TJSONObject then
    begin
      if DoOrderRow(TJSONObject(vResult), vRow) then
        Result := [vRow];
    end
    else if vResult is TJSONArray then
    begin
      for i := 0 to TJSONArray(vResult).Count - 1 do
        if (TJSONArray(vResult).Items[i] is TJSONObject) and
          DoOrderRow(TJSONObject(TJSONArray(vResult).Items[i]), vRow) then
          Result := Result + [vRow];
    end
    else
      raise EsgcTraderDeribitVenue.Create('Deribit orders: no result');
  finally
    vRoot.Free;
  end;
end;

function sgcTraderDeribitParseRestPositions(const aBody: string)
  : TArray<TsgcTraderDeribitPositionRow>;
var
  vRoot: TJSONObject;
begin
  vRoot := DoParseRoot(aBody, 'positions');
  try
    if not(vRoot.GetValue('result') is TJSONArray) then
      raise EsgcTraderDeribitVenue.Create('Deribit positions: no result');
    Result := DoPositionRows(vRoot.GetValue('result'));
  finally
    vRoot.Free;
  end;
end;

function sgcTraderDeribitParseRestAccount(const aBody: string)
  : TsgcTraderBalance;
var
  vRoot: TJSONObject;
begin
  vRoot := DoParseRoot(aBody, 'account summary');
  try
    if not(vRoot.GetValue('result') is TJSONObject) or
      not DoBalance(TJSONObject(vRoot.GetValue('result')), Result) then
      raise EsgcTraderDeribitVenue.Create('Deribit account summary: no result');
  finally
    vRoot.Free;
  end;
end;

function sgcTraderDeribitQuote(const aText: string): string;
var
  i: Integer;
begin
  Result := '"';
  for i := 1 to Length(aText) do
    case aText[i] of
      '"':
        Result := Result + '\"';
      '\':
        Result := Result + '\\';
    else
      if Ord(aText[i]) < 32 then
        Result := Result + '\u' + IntToHex(Ord(aText[i]), 4)
      else
        Result := Result + aText[i];
    end;
  Result := Result + '"';
end;

function sgcTraderDeribitOrderParams(const aOrder: TsgcTraderOrder;
  const aMarket: TsgcTraderDeribitMarket;
  out aMethod, aParams, aError: string): Boolean;
begin
  Result := False;
  aMethod := '';
  aParams := '';
  aError := '';
  if not(aOrder.OrderType in [totMarket, totLimit]) then
    aError := 'Deribit: market and limit orders only'
  else if aOrder.ReduceOnly and (aMarket.Kind = tmkSpot) then
    // ... spot holdings are balances: reduce_only is not supported on spot
    aError := 'Deribit spot: no reduce only orders'
  else if aOrder.Qty.Sign <= 0 then
    aError := 'Deribit: the amount must be positive'
  else if (aOrder.OrderType = totLimit) and (aOrder.Price.Sign <= 0) then
    aError := 'Deribit: a limit order needs a price'
  else if (aOrder.OrderType = totMarket) and (aOrder.TimeInForce = ttfPostOnly)
  then
    aError := 'Deribit: a market order cannot be post only'
  else if Length(aOrder.ClientOrderId) > CS_SGCTRADER_DERIBIT_LABEL_LEN then
    aError := 'Deribit: the label is longer than ' +
      IntToStr(CS_SGCTRADER_DERIBIT_LABEL_LEN) + ' characters';
  if aError <> '' then
    Exit;
  if aOrder.Side = tsBuy then
    aMethod := 'private/buy'
  else
    aMethod := 'private/sell';
  // ... the amount is in the base coin (contract size 1 on USDC perpetuals)
  aParams := '{"instrument_name":' + sgcTraderDeribitQuote(aMarket.Native) +
    ',"amount":' + aOrder.Qty.ToString;
  if aOrder.OrderType = totMarket then
    aParams := aParams + ',"type":"market"'
  else
    aParams := aParams + ',"type":"limit","price":' + aOrder.Price.ToString;
  if aOrder.ClientOrderId <> '' then
    aParams := aParams + ',"label":' + sgcTraderDeribitQuote
      (aOrder.ClientOrderId);
  case aOrder.TimeInForce of
    ttfIOC:
      aParams := aParams + ',"time_in_force":"immediate_or_cancel"';
    ttfFOK:
      aParams := aParams + ',"time_in_force":"fill_or_kill"';
    ttfPostOnly:
      // ... a crossing post only order is rejected, never repriced (a pair
      // ... routed to Coinbase Exchange requires reject_post_only)
      aParams := aParams + ',"post_only":true,"reject_post_only":true';
  end;
  if aOrder.ReduceOnly then
    aParams := aParams + ',"reduce_only":true';
  aParams := aParams + '}';
  Result := True;
end;

procedure sgcTraderDeribitEditParams(const aOrder: TsgcTraderOrder;
  const aNative: string; const aPrice, aQty: TsgcTraderDecimal;
  out aMethod, aParams: string);
begin
  if aOrder.ExchangeOrderId <> '' then
  begin
    aMethod := 'private/edit';
    aParams := '{"order_id":' + sgcTraderDeribitQuote(aOrder.ExchangeOrderId);
  end
  else
  begin
    aMethod := 'private/edit_by_label';
    aParams := '{"label":' + sgcTraderDeribitQuote(aOrder.ClientOrderId) +
      ',"instrument_name":' + sgcTraderDeribitQuote(aNative);
  end;
  aParams := aParams + ',"amount":' + aQty.ToString + ',"price":' +
    aPrice.ToString;
  if aOrder.TimeInForce = ttfPostOnly then
    aParams := aParams + ',"post_only":true,"reject_post_only":true';
  aParams := aParams + '}';
end;

function sgcTraderDeribitLabelCurrency(const aMarket
  : TsgcTraderDeribitMarket): string;
var
  vPos: Integer;
begin
  if aMarket.Kind = tmkLinearPerp then
    Exit('USDC');
  vPos := Pos('_', aMarket.Native);
  if vPos > 1 then
    Result := Copy(aMarket.Native, 1, vPos - 1)
  else
    Result := 'any';
end;

function sgcTraderDeribitAccountCurrencies(const aNatives: array of string)
  : TArray<string>;
var
  vList: TStringList;
  vPos, i: Integer;
begin
  vList := TStringList.Create;
  try
    vList.Sorted := True;
    vList.Duplicates := dupIgnore;
    vList.Add('USDC');
    for i := 0 to High(aNatives) do
    begin
      vPos := Pos('_', aNatives[i]);
      // ... a spot pair is BASE_QUOTE, a perpetual BASE_USDC-PERPETUAL
      if (vPos > 1) and (Pos('-', aNatives[i]) = 0) then
      begin
        vList.Add(Copy(aNatives[i], 1, vPos - 1));
        vList.Add(Copy(aNatives[i], vPos + 1, MaxInt));
      end;
    end;
    Result := vList.ToStringArray;
  finally
    vList.Free;
  end;
end;

end.
