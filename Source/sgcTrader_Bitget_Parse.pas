{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Bitget_Parse;

{$I sgcVer.inc}
{ Bitget parse and normalize functions of the public half, Unified Trading
  Account (V3) only. No network, no VCL.
  Sources, fetched 2026-11-26 (research) and checked live 2026-11-27:
  - https://www.bitget.com/docs/uta/quick-start (hosts, ping and pong)
  - https://www.bitget.com/docs/catalog/market-market-data/market-instruments
  - https://www.bitget.com/docs/uta/websocket/public/Order-Book-Channel
  - https://www.bitget.com/docs/uta/websocket/public/Tickers-Channel
  Symbols. The venue addresses a market by category and symbol: spot BTCUSDT
  is BTC/USDT, USDT-FUTURES BTCUSDT is BTC/USDT:USDT and USDC-FUTURES BTCPERP
  is BTC/USDC:USDC. The unified symbol comes from baseCoin and quoteCoin,
  never from the venue name. Delivery futures, the coin margined category,
  stock, metal and commodity tokens (symbolType other than crypto, isReality
  yes, isRwa YES) and offline markets are skipped and counted.
  Steps. Spot has no multiplier: tick = 10^-pricePrecision and lot =
  10^-quantityPrecision. Futures: tick = priceMultiplier and lot =
  quantityMultiplier (live 2026-11-27: priceMultiplier equals
  10^-pricePrecision on every perpetual, quantityMultiplier is larger on 23
  of them, for example SHIBUSDT quantityPrecision 0 and quantityMultiplier
  10000). Futures quantities are base units, so ContractSize is 1.
  Order book topic books: action snapshot first, then action update with
  seq and pseq (bspBitget rule of sgcTrader_OrderBook). The V3 channel
  documents no checksum. Levels are [price, size] string pairs, size 0
  removes the level, the book keeps maxDepth levels per side.

  Private half, sources fetched 2026-11-27:
  - https://www.bitget.com/docs/uta/websocket/private/Order-Channel,
  Fill-Channel, Positions-Channel and Account-Channel (instType UTA, topics
  order, fill, position, account)
  - https://www.bitget.com/api-doc/uta/trade/Place-Order (place, cancel,
  unfilled-orders, order-info), .../Modify-Order,
  https://www.bitget.com/docs/catalog/trading/position-management
  (current-position), https://www.bitget.com/docs/catalog/account/assets-balance
  (account/assets), https://www.bitget.com/api-doc/uta/account/Change-Leverage
  Private messages are rare: they are read with System.JSON. Prices, sizes
  and fees stay exact decimal text. Futures sizes are base units. }

interface

uses
  System.SysUtils, System.Classes, System.JSON, System.Generics.Collections,
  // sgc
  sgcTrader_Decimal, sgcTrader_Types, sgcTrader_JSONScan, sgcTrader_OrderBook,
  sgcTrader_Candles;

const
  CS_SGCTRADER_BITGET_CANDLES_MAX = 1000;
  CS_SGCTRADER_BITGET_OK = '00000';
  CS_SGCTRADER_BITGET_CAT_SPOT = 'SPOT';
  CS_SGCTRADER_BITGET_CAT_USDT = 'USDT-FUTURES';
  CS_SGCTRADER_BITGET_CAT_USDC = 'USDC-FUTURES';

type
  { a REST answer whose code is not 00000 }
  EsgcTraderBitgetVenue = class(Exception);

  { what the adapter keeps per market }
  TsgcTraderBitgetMarket = record
    Symbol: string;
    Native: string;
    { REST category (SPOT, USDT-FUTURES, USDC-FUTURES) }
    Category: string;
    { WebSocket instType (spot, usdt-futures, usdc-futures) }
    InstType: string;
    Futures: Boolean;
    PriceStep: TsgcTraderDecimal;
    QtyStep: TsgcTraderDecimal;
    PriceGrid: TsgcTraderJSONScanGrid;
    QtyGrid: TsgcTraderJSONScanGrid;
    function Init(const aInstrument: TsgcTraderInstrument): Boolean;
  end;

  TsgcTraderBitgetInstruments = record
    Items: TArray<TsgcTraderInstrument>;
    Skipped: Integer;
  end;

  TsgcTraderBitgetChannel = (bchNone, bchBook, bchTrades, bchTicker, bchCandles,
    bchPong, bchEvent, bchOther);

  { top level of one WS message }
  TsgcTraderBitgetRoute = record
    Channel: TsgcTraderBitgetChannel;
    Event: string;
    Action: string;
    Code: string;
    Msg: string;
    InstType: string;
    Topic: string;
    Native: string;
    Interval: string;
  end;

  { one books message; the arrays grow and are reused }
  TsgcTraderBitgetBookUpdate = record
    Bids: TArray<TsgcTraderBookLevel>;
    Asks: TArray<TsgcTraderBookLevel>;
    BidCount: Integer;
    AskCount: Integer;
    Snapshot: Boolean;
    Seq: Int64;
    PrevSeq: Int64;
    MaxDepth: Integer;
    Time: Int64;
    procedure Init(aCapacity: Integer);
    { the sequence info of the bspBitget rule }
    function SeqInfo: TsgcTraderBookSeqInfo;
  end;

  { the category and instType of an instrument, '' when not mapped }
function sgcTraderBitgetCategory(const aInstrument
  : TsgcTraderInstrument): string;
function sgcTraderBitgetInstType(const aCategory: string): string;
function sgcTraderBitgetMarketKey(const aInstType, aNative: string): string;
{ the candle interval as V3 names it (REST and WS), '' when none }
function sgcTraderBitgetIntervalText(aInterval: TsgcTraderInterval): string;
function sgcTraderBitgetTryTextToInterval(const aText: string;
  out aInterval: TsgcTraderInterval): Boolean;
{ '' when the body is a success answer, else "code: msg" }
function sgcTraderBitgetRestError(const aBody: string): string;
{ REST /api/v3/market/instruments of one category; raises
  EsgcTraderBitgetVenue }
function sgcTraderBitgetParseInstruments(const aBody, aCategory,
  aBrokerId: string): TsgcTraderBitgetInstruments;
{ REST /api/v2/public/time: serverTime in ms; raises EsgcTraderBitgetVenue }
function sgcTraderBitgetParseServerTime(const aBody: string): Int64;
{ REST /api/v3/market/candles rows (start, open, high, low, close, base
  volume, quote volume), oldest first; a bar is closed when it ended at or
  before aNowMs; raises EsgcTraderBitgetVenue }
function sgcTraderBitgetParseCandles(const aBody: string;
  aIntervalMs, aNowMs: Int64): TArray<TsgcTraderCandle>;
function sgcTraderBitgetRoute(const aRaw: string;
  out aRoute: TsgcTraderBitgetRoute): Boolean;
function sgcTraderBitgetParseBook(const aRaw: string;
  const aMarket: TsgcTraderBitgetMarket;
  var aBook: TsgcTraderBitgetBookUpdate): Boolean;
{ publicTrade; the venue sends the newest first, the result is oldest first }
function sgcTraderBitgetParseTrades(const aRaw: string;
  const aMarket: TsgcTraderBitgetMarket;
  out aTrades: TArray<TsgcTraderTrade>): Boolean;
{ ticker; absent fields are kept. On a perpetual aHasFunding is True and
  aFunding holds fundingRate, nextFundingTime, markPrice and indexPrice }
function sgcTraderBitgetParseTicker(const aRaw: string;
  const aMarket: TsgcTraderBitgetMarket; var aTicker: TsgcTraderTicker;
  var aFunding: TsgcTraderFunding; out aHasFunding: Boolean): Boolean;
{ kline push (the bar that is still open); Volume in base units }
function sgcTraderBitgetParseWSCandles(const aRaw: string;
  out aCandles: TArray<TsgcTraderCandle>): Boolean;

{ private half }
const
  CS_SGCTRADER_BITGET_CLIENT_OID_MAX = 32;

type
  { one order of the order channel, unfilled-orders or order-info }
  TsgcTraderBitgetOrderRow = record
    InstType: string;
    Native: string;
    OrderId: string;
    ClientOid: string;
    Side: string;
    OrderType: string;
    Tif: string;
    Status: string;
    CancelReason: string;
    Price: TsgcTraderDecimal;
    Qty: TsgcTraderDecimal;
    FilledQty: TsgcTraderDecimal;
    AvgPrice: TsgcTraderDecimal;
    ReduceOnly: Boolean;
    CreateMs: Int64;
    UpdateMs: Int64;
  end;

  { one execution of the fill channel }
  TsgcTraderBitgetFillRow = record
    InstType: string;
    Native: string;
    ExecId: string;
    OrderId: string;
    ClientOid: string;
    Side: string;
    Scope: string;
    Price: TsgcTraderDecimal;
    Qty: TsgcTraderDecimal;
    Fee: TsgcTraderDecimal;
    FeeCoin: string;
    TimeMs: Int64;
  end;

  { one position of the position channel or current-position }
  TsgcTraderBitgetPositionRow = record
    InstType: string;
    Native: string;
    PosSide: string;
    HoldMode: string;
    MarginMode: string;
    Status: string;
    Size: TsgcTraderDecimal;
    AvgPrice: TsgcTraderDecimal;
    MarkPrice: TsgcTraderDecimal;
    LiqPrice: TsgcTraderDecimal;
    UnrealizedPnL: Double;
    Margin: Double;
    Leverage: Integer;
    UpdateMs: Int64;
  end;

  TsgcTraderBitgetPrivateKind = (bpkNone, bpkLogin, bpkSubscribe, bpkError,
    bpkOrder, bpkFill, bpkPosition, bpkAccount, bpkOther);

  { one message of the private connection (instType UTA) }
  TsgcTraderBitgetPrivate = record
    Kind: TsgcTraderBitgetPrivateKind;
    Event: string;
    Code: string;
    Msg: string;
    Topic: string;
    Orders: TArray<TsgcTraderBitgetOrderRow>;
    Fills: TArray<TsgcTraderBitgetFillRow>;
    Positions: TArray<TsgcTraderBitgetPositionRow>;
    Balances: TArray<TsgcTraderBalance>;
  end;

  { clientOid: 1 to 32 of letters, digits and . : / _ - (place-order page) }
function sgcTraderBitgetClientOidValid(const aClientOid: string): Boolean;
{ timeInForce of place-order; '' for a market order (the venue runs it as
  ioc) }
function sgcTraderBitgetTifText(const aOrder: TsgcTraderOrder): string;
{ the code field of an answer, '' when none }
function sgcTraderBitgetErrorCode(const aBody: string): string;
{ True for the codes of an order the venue does not know }
function sgcTraderBitgetIsUnknownOrder(const aCode: string): Boolean;
{ False for pong and for text that is not a JSON object }
function sgcTraderBitgetParsePrivate(const aRaw: string;
  out aMsg: TsgcTraderBitgetPrivate): Boolean;
{ place-order, modify-order and cancel-order: data.orderId; raises
  EsgcTraderBitgetVenue }
function sgcTraderBitgetParseOrderAck(const aBody: string): string;
{ unfilled-orders: data.list and data.cursor; raises EsgcTraderBitgetVenue }
function sgcTraderBitgetParseOrderList(const aBody: string; out aCursor: string)
  : TArray<TsgcTraderBitgetOrderRow>;
{ order-info: False when data holds no order; raises EsgcTraderBitgetVenue }
function sgcTraderBitgetParseOrderInfo(const aBody: string;
  out aRow: TsgcTraderBitgetOrderRow): Boolean;
{ current-position: data.list; raises EsgcTraderBitgetVenue }
function sgcTraderBitgetParsePositions(const aBody: string)
  : TArray<TsgcTraderBitgetPositionRow>;
{ account/assets: data.assets; raises EsgcTraderBitgetVenue }
function sgcTraderBitgetParseAssets(const aBody: string)
  : TArray<TsgcTraderBalance>;
function sgcTraderBitgetMapOrder(const aRow: TsgcTraderBitgetOrderRow;
  const aMarket: TsgcTraderBitgetMarket; out aOrder: TsgcTraderOrder): Boolean;
function sgcTraderBitgetMapFill(const aRow: TsgcTraderBitgetFillRow;
  const aMarket: TsgcTraderBitgetMarket; out aFill: TsgcTraderFill): Boolean;
{ False for a hedge mode row: sgcTrader trades one way positions only }
function sgcTraderBitgetMapPosition(const aRow: TsgcTraderBitgetPositionRow;
  const aMarket: TsgcTraderBitgetMarket;
  out aPosition: TsgcTraderPosition): Boolean;

implementation

function DoFloat(const aText: string): Double;
begin
  Result := StrToFloatDef(aText, 0, TFormatSettings.Invariant);
end;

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

function DoPow10(const aText: string; out aStep: TsgcTraderDecimal): Boolean;
var
  vPrecision: Integer;
begin
  vPrecision := StrToIntDef(aText, -1);
  Result := (vPrecision >= 0) and (vPrecision <= 18);
  if Result then
    aStep := TsgcTraderDecimal.Create(1, Byte(vPrecision));
end;

function sgcTraderBitgetCategory(const aInstrument
  : TsgcTraderInstrument): string;
begin
  if aInstrument.Kind = tmkSpot then
    Result := CS_SGCTRADER_BITGET_CAT_SPOT
  else if (aInstrument.Kind = tmkLinearPerp) and
    (aInstrument.Symbol.Settle = 'USDT') then
    Result := CS_SGCTRADER_BITGET_CAT_USDT
  else if (aInstrument.Kind = tmkLinearPerp) and
    (aInstrument.Symbol.Settle = 'USDC') then
    Result := CS_SGCTRADER_BITGET_CAT_USDC
  else
    Result := '';
end;

function sgcTraderBitgetInstType(const aCategory: string): string;
begin
  // ... the WebSocket names the categories in lower case
  Result := LowerCase(aCategory);
end;

function sgcTraderBitgetMarketKey(const aInstType, aNative: string): string;
begin
  Result := aInstType + '|' + aNative;
end;

function TsgcTraderBitgetMarket.Init(const aInstrument
  : TsgcTraderInstrument): Boolean;
begin
  Symbol := aInstrument.Symbol.ToString;
  Native := aInstrument.NativeSymbol;
  Category := sgcTraderBitgetCategory(aInstrument);
  InstType := sgcTraderBitgetInstType(Category);
  Futures := aInstrument.Kind = tmkLinearPerp;
  PriceStep := aInstrument.PriceTick;
  QtyStep := aInstrument.LotStep;
  Result := (Category <> '') and (PriceStep.Sign > 0) and (QtyStep.Sign > 0) and
    PriceGrid.Init(PriceStep) and QtyGrid.Init(QtyStep);
end;

procedure TsgcTraderBitgetBookUpdate.Init(aCapacity: Integer);
begin
  if aCapacity < 16 then
    aCapacity := 16;
  SetLength(Bids, aCapacity);
  SetLength(Asks, aCapacity);
  BidCount := 0;
  AskCount := 0;
end;

function TsgcTraderBitgetBookUpdate.SeqInfo: TsgcTraderBookSeqInfo;
begin
  Result := Default (TsgcTraderBookSeqInfo);
  Result.LastId := Seq;
  Result.PrevSeq := PrevSeq;
  Result.IsSnapshot := Snapshot;
  Result.EventTime := Time;
  Result.Depth := MaxDepth;
end;

function sgcTraderBitgetIntervalText(aInterval: TsgcTraderInterval): string;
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
      Result := '1H';
    ti4h:
      Result := '4H';
    ti1d:
      Result := '1D';
    // ... REST answered 1W bars opening on Monday 00:00 UTC (live 2026-11-27)
    ti1w:
      Result := '1W';
  else
    Result := '';
  end;
end;

function sgcTraderBitgetTryTextToInterval(const aText: string;
  out aInterval: TsgcTraderInterval): Boolean;
var
  i: TsgcTraderInterval;
begin
  Result := False;
  aInterval := ti1m;
  if aText = '' then
    Exit;
  for i := Low(TsgcTraderInterval) to High(TsgcTraderInterval) do
    if sgcTraderBitgetIntervalText(i) = aText then
    begin
      aInterval := i;
      Exit(True);
    end;
end;

function sgcTraderBitgetRestError(const aBody: string): string;
var
  vValue: TJSONValue;
  vCode: string;
begin
  vValue := TJSONObject.ParseJSONValue(aBody);
  try
    if not(vValue is TJSONObject) then
      Exit('malformed answer');
    vCode := DoText(TJSONObject(vValue), 'code');
    if vCode = CS_SGCTRADER_BITGET_OK then
      Result := ''
    else
      Result := vCode + ': ' + DoText(TJSONObject(vValue), 'msg');
  finally
    vValue.Free;
  end;
end;

function DoParseData(const aBody, aWhat: string): TJSONObject;
var
  vValue: TJSONValue;
  vError: string;
begin
  vValue := TJSONObject.ParseJSONValue(aBody);
  if (vValue is TJSONObject) and
    (DoText(TJSONObject(vValue), 'code') = CS_SGCTRADER_BITGET_OK) and
    (TJSONObject(vValue).GetValue('data') <> nil) then
    Exit(TJSONObject(vValue));
  vValue.Free;
  vError := sgcTraderBitgetRestError(aBody);
  if vError = '' then
    vError := 'malformed ' + aWhat;
  raise EsgcTraderBitgetVenue.Create('Bitget: ' + vError);
end;

function sgcTraderBitgetParseInstruments(const aBody, aCategory,
  aBrokerId: string): TsgcTraderBitgetInstruments;
var
  vRoot: TJSONObject;
  vData, vValue: TJSONValue;
  vObject: TJSONObject;
  vInstrument: TsgcTraderInstrument;
  vBase, vQuote, vStatus: string;
  vFutures: Boolean;
  vMaker, vTaker: TsgcTraderDecimal;
begin
  Result.Items := nil;
  Result.Skipped := 0;
  vFutures := aCategory <> CS_SGCTRADER_BITGET_CAT_SPOT;
  vRoot := DoParseData(aBody, 'instruments');
  try
    vData := vRoot.GetValue('data');
    if not(vData is TJSONArray) then
      raise EsgcTraderBitgetVenue.Create('Bitget: malformed instruments');
    for vValue in TJSONArray(vData) do
    begin
      if not(vValue is TJSONObject) then
      begin
        Inc(Result.Skipped);
        Continue;
      end;
      vObject := TJSONObject(vValue);
      vBase := DoText(vObject, 'baseCoin');
      vQuote := DoText(vObject, 'quoteCoin');
      vStatus := DoText(vObject, 'status');
      // ... crypto only: tokenized stocks, metals and commodities, delivery
      // ... futures, offline markets and quote coins that do not match the
      // ... category are skipped
      if (vBase = '') or (vQuote = '') or (DoText(vObject, 'symbol') = '') or
        (DoText(vObject, 'category') <> aCategory) or
        (DoText(vObject, 'symbolType') <> 'crypto') or
        SameText(DoText(vObject, 'isReality'), 'yes') or
        SameText(DoText(vObject, 'isRwa'), 'yes') or (vStatus = 'offline') or
        (vFutures and (DoText(vObject, 'type') <> 'perpetual')) or
        ((aCategory = CS_SGCTRADER_BITGET_CAT_USDT) and (vQuote <> 'USDT')) or
        ((aCategory = CS_SGCTRADER_BITGET_CAT_USDC) and (vQuote <> 'USDC')) then
      begin
        Inc(Result.Skipped);
        Continue;
      end;
      vInstrument := Default (TsgcTraderInstrument);
      vInstrument.BrokerId := aBrokerId;
      vInstrument.Symbol.Base := vBase;
      vInstrument.Symbol.Quote := vQuote;
      vInstrument.NativeSymbol := DoText(vObject, 'symbol');
      if not DoPow10(DoText(vObject, 'pricePrecision'), vInstrument.PriceTick)
        or not DoPow10(DoText(vObject, 'quantityPrecision'), vInstrument.LotStep)
      then
      begin
        Inc(Result.Skipped);
        Continue;
      end;
      if vFutures then
      begin
        vInstrument.Symbol.Settle := vQuote;
        vInstrument.Symbol.Kind := tmkLinearPerp;
        vInstrument.Kind := tmkLinearPerp;
        vInstrument.PriceTick := DoDecimalOr(DoText(vObject, 'priceMultiplier'),
          vInstrument.PriceTick);
        vInstrument.LotStep :=
          DoDecimalOr(DoText(vObject, 'quantityMultiplier'),
          vInstrument.LotStep);
        vInstrument.MaxLeverage :=
          StrToIntDef(DoText(vObject, 'maxLeverage'), 1);
      end
      else
      begin
        vInstrument.Symbol.Settle := '';
        vInstrument.Symbol.Kind := tmkSpot;
        vInstrument.Kind := tmkSpot;
        vInstrument.MaxLeverage := 1;
      end;
      if (vInstrument.PriceTick.Sign <= 0) or (vInstrument.LotStep.Sign <= 0)
      then
      begin
        Inc(Result.Skipped);
        Continue;
      end;
      // ... minOrderQty 0 (spot BTCUSDT, live): one lot
      vInstrument.MinQty := DoDecimalOr(DoText(vObject, 'minOrderQty'),
        TsgcTraderDecimal.Zero);
      if vInstrument.MinQty.Sign <= 0 then
        vInstrument.MinQty := vInstrument.LotStep;
      // ... maxOrderQty 0: no limit
      vInstrument.MaxQty := DoDecimalOr(DoText(vObject, 'maxOrderQty'),
        TsgcTraderDecimal.Zero);
      vInstrument.MinNotional := DoDecimalOr(DoText(vObject, 'minOrderAmount'),
        TsgcTraderDecimal.Zero);
      vInstrument.ContractSize := TsgcTraderDecimal.Create(1, 0);
      if vStatus = 'online' then
        vInstrument.Status := tisTrading
      else
        vInstrument.Status := tisHalted;
      // ... the futures answer carries the public default fee fractions
      // ... (makerFeeRate 0.0002), the spot answer has no fee field
      if TsgcTraderDecimal.TryParse(DoText(vObject, 'makerFeeRate'), vMaker) and
        TsgcTraderDecimal.TryParse(DoText(vObject, 'takerFeeRate'), vTaker) then
        sgcTraderSetFees(vInstrument, vMaker, vTaker, True);
      Result.Items := Result.Items + [vInstrument];
    end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderBitgetParseServerTime(const aBody: string): Int64;
var
  vRoot: TJSONObject;
  vData: TJSONValue;
begin
  vRoot := DoParseData(aBody, 'server time');
  try
    vData := vRoot.GetValue('data');
    if vData is TJSONObject then
      Result := StrToInt64Def(DoText(TJSONObject(vData), 'serverTime'), 0)
    else
      Result := 0;
  finally
    vRoot.Free;
  end;
  if Result <= 0 then
    raise EsgcTraderBitgetVenue.Create('Bitget: malformed server time');
end;

function sgcTraderBitgetParseCandles(const aBody: string;
  aIntervalMs, aNowMs: Int64): TArray<TsgcTraderCandle>;
var
  vRoot: TJSONObject;
  vData, vValue: TJSONValue;
  vRow: TJSONArray;
  vCandle: TsgcTraderCandle;
  i: Integer;
begin
  Result := nil;
  vRoot := DoParseData(aBody, 'candles');
  try
    vData := vRoot.GetValue('data');
    if not(vData is TJSONArray) then
      raise EsgcTraderBitgetVenue.Create('Bitget: malformed candles');
    for vValue in TJSONArray(vData) do
    begin
      if not(vValue is TJSONArray) or (TJSONArray(vValue).Count < 6) then
        raise EsgcTraderBitgetVenue.Create('Bitget: malformed candle');
      vRow := TJSONArray(vValue);
      vCandle := Default (TsgcTraderCandle);
      vCandle.OpenTime := StrToInt64Def(vRow.Items[0].Value, 0);
      vCandle.Open := DoFloat(vRow.Items[1].Value);
      vCandle.High := DoFloat(vRow.Items[2].Value);
      vCandle.Low := DoFloat(vRow.Items[3].Value);
      vCandle.Close := DoFloat(vRow.Items[4].Value);
      vCandle.Volume := DoFloat(vRow.Items[5].Value);
      vCandle.Closed := vCandle.OpenTime + aIntervalMs <= aNowMs;
      Result := Result + [vCandle];
    end;
  finally
    vRoot.Free;
  end;
  // ... the venue answers oldest first (live 2026-11-27); keep it so
  if (Length(Result) > 1) and (Result[0].OpenTime > Result[High(Result)
    ].OpenTime) then
    for i := 0 to Length(Result) div 2 - 1 do
    begin
      vCandle := Result[i];
      Result[i] := Result[High(Result) - i];
      Result[High(Result) - i] := vCandle;
    end;
end;

function DoReadStr(var aScan: TsgcTraderJSONScan; out aValue: string): Boolean;
var
  vText: TsgcTraderJSONScanRange;
begin
  Result := aScan.ReadText(vText);
  if Result then
    aValue := vText.ToString
  else
    aValue := '';
end;

function DoReadInt(var aScan: TsgcTraderJSONScan; out aValue: Int64): Boolean;
var
  vText: TsgcTraderJSONScanRange;
begin
  Result := aScan.ReadText(vText) and vText.TryToInt64(aValue);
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

function DoReadArg(var aScan: TsgcTraderJSONScan;
  var aRoute: TsgcTraderBitgetRoute): Boolean;
var
  vKey: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
begin
  Result := False;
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
    if vKey.Match('instType') then
      vOK := DoReadStr(aScan, aRoute.InstType)
    else if vKey.Match('topic') then
      vOK := DoReadStr(aScan, aRoute.Topic)
    else if vKey.Match('symbol') then
      vOK := DoReadStr(aScan, aRoute.Native)
    else if vKey.Match('interval') then
      vOK := DoReadStr(aScan, aRoute.Interval)
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := True;
end;

function sgcTraderBitgetRoute(const aRaw: string;
  out aRoute: TsgcTraderBitgetRoute): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
begin
  Result := False;
  aRoute := Default (TsgcTraderBitgetRoute);
  // ... the answer to the text ping
  if aRaw = 'pong' then
  begin
    aRoute.Channel := bchPong;
    Exit(True);
  end;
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
    if vKey.Match('event') then
      vOK := DoReadStr(vScan, aRoute.Event)
    else if vKey.Match('action') then
      vOK := DoReadStr(vScan, aRoute.Action)
    else if vKey.Match('code') then
      vOK := DoReadStr(vScan, aRoute.Code)
    else if vKey.Match('msg') then
      vOK := DoReadStr(vScan, aRoute.Msg)
    else if vKey.Match('arg') then
      vOK := DoReadArg(vScan, aRoute)
    else
      vOK := vScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  if aRoute.Event <> '' then
    aRoute.Channel := bchEvent
  else if (aRoute.Topic = 'books') or (aRoute.Topic = 'books1') or
    (aRoute.Topic = 'books5') or (aRoute.Topic = 'books50') then
    aRoute.Channel := bchBook
  else if aRoute.Topic = 'publicTrade' then
    aRoute.Channel := bchTrades
  else if aRoute.Topic = 'ticker' then
    aRoute.Channel := bchTicker
  else if aRoute.Topic = 'kline' then
    aRoute.Channel := bchCandles
  else
    aRoute.Channel := bchOther;
  Result := True;
end;

function DoReadLevels(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderBitgetMarket;
  var aLevels: TArray<TsgcTraderBookLevel>; var aCount: Integer): Boolean;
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

function DoReadBookItem(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderBitgetMarket;
  var aBook: TsgcTraderBitgetBookUpdate): Boolean;
var
  vKey: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
  vDepth: Int64;
begin
  Result := False;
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
    if vKey.Match('b') then
      vOK := DoReadLevels(aScan, aMarket, aBook.Bids, aBook.BidCount)
    else if vKey.Match('a') then
      vOK := DoReadLevels(aScan, aMarket, aBook.Asks, aBook.AskCount)
    else if vKey.Match('seq') then
      vOK := DoReadInt(aScan, aBook.Seq)
    else if vKey.Match('pseq') then
      vOK := DoReadInt(aScan, aBook.PrevSeq)
    else if vKey.Match('ts') then
      vOK := DoReadInt(aScan, aBook.Time)
    else if vKey.Match('maxDepth') or vKey.Match('maxdepth') then
    begin
      // ... the doc example writes maxDepth, the live pushes maxdepth
      vOK := DoReadInt(aScan, vDepth);
      if vOK and (vDepth > 0) and (vDepth <= MaxInt) then
        aBook.MaxDepth := Integer(vDepth);
    end
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := True;
end;

function sgcTraderBitgetParseBook(const aRaw: string;
  const aMarket: TsgcTraderBitgetMarket;
  var aBook: TsgcTraderBitgetBookUpdate): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey, vText: TsgcTraderJSONScanRange;
  vFirst, vItem, vOK: Boolean;
  vItems: Integer;
begin
  Result := False;
  aBook.BidCount := 0;
  aBook.AskCount := 0;
  aBook.Snapshot := False;
  aBook.Seq := 0;
  aBook.PrevSeq := 0;
  aBook.MaxDepth := 0;
  aBook.Time := 0;
  vItems := 0;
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
    if vKey.Match('action') then
    begin
      vOK := vScan.ReadString(vText);
      aBook.Snapshot := vOK and vText.Match('snapshot');
    end
    else if vKey.Match('data') then
    begin
      vOK := vScan.BeginArray;
      vItem := True;
      while vOK do
      begin
        case vScan.NextElement(vItem) of
          jssError:
            vOK := False;
          jssEnd:
            Break;
        else
          begin
            // ... one book per push
            Inc(vItems);
            vOK := (vItems = 1) and DoReadBookItem(vScan, aMarket, aBook);
          end;
        end;
      end;
    end
    else
      vOK := vScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := (vItems = 1) and (aBook.Seq > 0);
end;

function DoReadTrade(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderBitgetMarket; out aTrade: TsgcTraderTrade): Boolean;
var
  vKey, vText: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
begin
  Result := False;
  aTrade := Default (TsgcTraderTrade);
  aTrade.Symbol := aMarket.Symbol;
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
    if vKey.Match('i') then
      vOK := DoReadStr(aScan, aTrade.TradeId)
    else if vKey.Match('p') then
      vOK := DoReadDecimal(aScan, aTrade.Price)
    else if vKey.Match('v') then
      // ... base units on spot and on the perpetuals
      vOK := DoReadDecimal(aScan, aTrade.Qty)
    else if vKey.Match('S') then
    begin
      vOK := aScan.ReadString(vText);
      if vOK and vText.Match('sell') then
        aTrade.Side := tsSell
      else
        aTrade.Side := tsBuy;
    end
    else if vKey.Match('T') then
      vOK := DoReadInt(aScan, aTrade.Time)
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := (aTrade.TradeId <> '') and (aTrade.Price.Sign > 0) and
    (aTrade.Qty.Sign > 0);
end;

function sgcTraderBitgetParseTrades(const aRaw: string;
  const aMarket: TsgcTraderBitgetMarket;
  out aTrades: TArray<TsgcTraderTrade>): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey: TsgcTraderJSONScanRange;
  vTrade: TsgcTraderTrade;
  vFirst, vItem, vOK: Boolean;
  i: Integer;
begin
  Result := False;
  aTrades := nil;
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
    if vKey.Match('data') then
    begin
      vOK := vScan.BeginArray;
      vItem := True;
      while vOK do
      begin
        case vScan.NextElement(vItem) of
          jssError:
            vOK := False;
          jssEnd:
            Break;
        else
          begin
            vOK := DoReadTrade(vScan, aMarket, vTrade);
            if vOK then
              aTrades := aTrades + [vTrade];
          end;
        end;
      end;
    end
    else
      vOK := vScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  // ... newest first on the wire (live 2026-11-27): oldest first here
  if (Length(aTrades) > 1) and (aTrades[0].Time >= aTrades[High(aTrades)].Time)
  then
    for i := 0 to Length(aTrades) div 2 - 1 do
    begin
      vTrade := aTrades[i];
      aTrades[i] := aTrades[High(aTrades) - i];
      aTrades[High(aTrades) - i] := vTrade;
    end;
  Result := True;
end;

function DoReadTickerItem(var aScan: TsgcTraderJSONScan;
  var aTicker: TsgcTraderTicker; var aFunding: TsgcTraderFunding;
  out aHasFunding: Boolean): Boolean;
var
  vKey: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
  vValue: Double;
begin
  Result := False;
  aHasFunding := False;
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
    if vKey.Match('lastPrice') then
      vOK := DoReadDouble(aScan, aTicker.Last)
    else if vKey.Match('bid1Price') then
      vOK := DoReadDouble(aScan, aTicker.Bid)
    else if vKey.Match('ask1Price') then
      vOK := DoReadDouble(aScan, aTicker.Ask)
    else if vKey.Match('bid1Size') then
      vOK := DoReadDouble(aScan, aTicker.BidQty)
    else if vKey.Match('ask1Size') then
      vOK := DoReadDouble(aScan, aTicker.AskQty)
    else if vKey.Match('highPrice24h') then
      vOK := DoReadDouble(aScan, aTicker.High24h)
    else if vKey.Match('lowPrice24h') then
      vOK := DoReadDouble(aScan, aTicker.Low24h)
    else if vKey.Match('volume24h') then
      vOK := DoReadDouble(aScan, aTicker.Volume24h)
    else if vKey.Match('turnover24h') then
      vOK := DoReadDouble(aScan, aTicker.QuoteVolume24h)
    else if vKey.Match('price24hPcnt') then
    begin
      // ... a fraction: 0.01833 is 1.833 %
      vOK := DoReadDouble(aScan, vValue);
      if vOK then
        aTicker.Change24hPct := vValue * 100;
    end
    else if vKey.Match('fundingRate') then
    begin
      vOK := DoReadDouble(aScan, aFunding.Rate);
      aHasFunding := aHasFunding or vOK;
    end
    else if vKey.Match('nextFundingTime') then
      vOK := DoReadInt(aScan, aFunding.NextTime)
    else if vKey.Match('markPrice') then
    begin
      vOK := DoReadDouble(aScan, aFunding.MarkPrice);
      aHasFunding := aHasFunding or vOK;
    end
    else if vKey.Match('indexPrice') then
      vOK := DoReadDouble(aScan, aFunding.IndexPrice)
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := True;
end;

function sgcTraderBitgetParseTicker(const aRaw: string;
  const aMarket: TsgcTraderBitgetMarket; var aTicker: TsgcTraderTicker;
  var aFunding: TsgcTraderFunding; out aHasFunding: Boolean): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey: TsgcTraderJSONScanRange;
  vFirst, vItem, vOK, vFunding: Boolean;
  vItems: Integer;
  vTime: Int64;
begin
  Result := False;
  aHasFunding := False;
  aTicker.Symbol := aMarket.Symbol;
  aFunding.Symbol := aMarket.Symbol;
  vItems := 0;
  vTime := 0;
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
    if vKey.Match('data') then
    begin
      vOK := vScan.BeginArray;
      vItem := True;
      while vOK do
      begin
        case vScan.NextElement(vItem) of
          jssError:
            vOK := False;
          jssEnd:
            Break;
        else
          begin
            Inc(vItems);
            vOK := (vItems = 1) and DoReadTickerItem(vScan, aTicker, aFunding,
              vFunding);
            aHasFunding := vOK and vFunding and aMarket.Futures;
          end;
        end;
      end;
    end
    else if vKey.Match('ts') then
      vOK := DoReadInt(vScan, vTime)
    else
      vOK := vScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  if vTime > 0 then
    aTicker.Time := vTime;
  Result := vItems = 1;
end;

function DoReadCandle(var aScan: TsgcTraderJSONScan;
  out aCandle: TsgcTraderCandle): Boolean;
var
  vKey: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
begin
  Result := False;
  aCandle := Default (TsgcTraderCandle);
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
      vOK := DoReadInt(aScan, aCandle.OpenTime)
    else if vKey.Match('open') then
      vOK := DoReadDouble(aScan, aCandle.Open)
    else if vKey.Match('high') then
      vOK := DoReadDouble(aScan, aCandle.High)
    else if vKey.Match('low') then
      vOK := DoReadDouble(aScan, aCandle.Low)
    else if vKey.Match('close') then
      vOK := DoReadDouble(aScan, aCandle.Close)
    else if vKey.Match('volume') then
      vOK := DoReadDouble(aScan, aCandle.Volume)
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  // ... the push carries no closed flag: the bar of a push is still open
  aCandle.Closed := False;
  Result := aCandle.OpenTime > 0;
end;

function sgcTraderBitgetParseWSCandles(const aRaw: string;
  out aCandles: TArray<TsgcTraderCandle>): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey: TsgcTraderJSONScanRange;
  vCandle: TsgcTraderCandle;
  vFirst, vItem, vOK: Boolean;
begin
  Result := False;
  aCandles := nil;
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
    if vKey.Match('data') then
    begin
      vOK := vScan.BeginArray;
      vItem := True;
      while vOK do
      begin
        case vScan.NextElement(vItem) of
          jssError:
            vOK := False;
          jssEnd:
            Break;
        else
          begin
            vOK := DoReadCandle(vScan, vCandle);
            if vOK then
              aCandles := aCandles + [vCandle];
          end;
        end;
      end;
    end
    else
      vOK := vScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := Length(aCandles) > 0;
end;

{ private half }

function sgcTraderBitgetClientOidValid(const aClientOid: string): Boolean;
var
  vChar: Char;
begin
  Result := (aClientOid <> '') and
    (Length(aClientOid) <= CS_SGCTRADER_BITGET_CLIENT_OID_MAX);
  if Result then
    for vChar in aClientOid do
      if not CharInSet(vChar, ['0' .. '9', 'A' .. 'Z', 'a' .. 'z', '.', ':',
        '/', '_', '-']) then
        Exit(False);
end;

function sgcTraderBitgetTifText(const aOrder: TsgcTraderOrder): string;
begin
  if aOrder.OrderType = totMarket then
    Exit('');
  case aOrder.TimeInForce of
    ttfIOC:
      Result := 'ioc';
    ttfFOK:
      Result := 'fok';
    ttfPostOnly:
      Result := 'post_only';
  else
    Result := 'gtc';
  end;
end;

function sgcTraderBitgetErrorCode(const aBody: string): string;
var
  vValue: TJSONValue;
begin
  Result := '';
  vValue := TJSONObject.ParseJSONValue(aBody);
  try
    if vValue is TJSONObject then
      Result := DoText(TJSONObject(vValue), 'code');
  finally
    vValue.Free;
  end;
end;

function sgcTraderBitgetIsUnknownOrder(const aCode: string): Boolean;
begin
  // ... 24056 notExisted is the V3 code (cancel-symbol-order example);
  // ... 40768, 43001 and 22001 are the order does not exist codes of V2
  Result := (aCode = '24056') or (aCode = '40768') or (aCode = '43001') or
    (aCode = '22001');
end;

function DoTimeMs(aObject: TJSONObject; const aName: string): Int64;
begin
  Result := StrToInt64Def(DoText(aObject, aName), 0);
end;

function DoTextOr(aObject: TJSONObject; const aName, aOther: string): string;
begin
  Result := DoText(aObject, aName);
  if Result = '' then
    Result := DoText(aObject, aOther);
end;

function DoInstTypeOf(aObject: TJSONObject): string;
var
  vCategory, vCoin: string;
begin
  vCategory := UpperCase(DoText(aObject, 'category'));
  if vCategory = '' then
  begin
    // ... the position channel names no category: the margin coin does
    vCoin := UpperCase(DoText(aObject, 'marginCoin'));
    if vCoin = 'USDT' then
      vCategory := CS_SGCTRADER_BITGET_CAT_USDT
    else if vCoin = 'USDC' then
      vCategory := CS_SGCTRADER_BITGET_CAT_USDC;
  end;
  if vCategory = '' then
    Result := ''
  else
    Result := sgcTraderBitgetInstType(vCategory);
end;

function DoReadOrder(aObject: TJSONObject;
  out aRow: TsgcTraderBitgetOrderRow): Boolean;
begin
  aRow := Default (TsgcTraderBitgetOrderRow);
  aRow.OrderId := DoText(aObject, 'orderId');
  aRow.Native := DoText(aObject, 'symbol');
  aRow.InstType := DoInstTypeOf(aObject);
  Result := (aRow.OrderId <> '') and (aRow.Native <> '') and
    (aRow.InstType <> '');
  if not Result then
    Exit;
  aRow.ClientOid := DoText(aObject, 'clientOid');
  aRow.Side := DoText(aObject, 'side');
  aRow.OrderType := DoText(aObject, 'orderType');
  aRow.Tif := DoText(aObject, 'timeInForce');
  aRow.Status := DoText(aObject, 'orderStatus');
  aRow.CancelReason := DoText(aObject, 'cancelReason');
  aRow.Price := DoDecimalOr(DoText(aObject, 'price'), TsgcTraderDecimal.Zero);
  aRow.Qty := DoDecimalOr(DoText(aObject, 'qty'), TsgcTraderDecimal.Zero);
  aRow.FilledQty := DoDecimalOr(DoText(aObject, 'cumExecQty'),
    TsgcTraderDecimal.Zero);
  aRow.AvgPrice := DoDecimalOr(DoText(aObject, 'avgPrice'),
    TsgcTraderDecimal.Zero);
  aRow.ReduceOnly := SameText(DoText(aObject, 'reduceOnly'), 'yes');
  aRow.CreateMs := DoTimeMs(aObject, 'createdTime');
  aRow.UpdateMs := DoTimeMs(aObject, 'updatedTime');
  if aRow.UpdateMs = 0 then
    aRow.UpdateMs := aRow.CreateMs;
end;

procedure DoReadFee(aObject: TJSONObject; out aFee: TsgcTraderDecimal;
  out aCoin: string);
var
  vValue, vItem: TJSONValue;
begin
  aFee := TsgcTraderDecimal.Zero;
  aCoin := '';
  vValue := aObject.GetValue('feeDetail');
  if not(vValue is TJSONArray) then
    Exit;
  // ... one entry per fee coin: the first coin, its entries summed
  for vItem in TJSONArray(vValue) do
    if vItem is TJSONObject then
    begin
      if aCoin = '' then
        aCoin := UpperCase(DoText(TJSONObject(vItem), 'feeCoin'));
      if SameText(DoText(TJSONObject(vItem), 'feeCoin'), aCoin) then
        aFee := aFee + DoDecimalOr(DoText(TJSONObject(vItem), 'fee'),
          TsgcTraderDecimal.Zero);
    end;
end;

function DoReadFill(aObject: TJSONObject;
  out aRow: TsgcTraderBitgetFillRow): Boolean;
begin
  aRow := Default (TsgcTraderBitgetFillRow);
  aRow.ExecId := DoText(aObject, 'execId');
  aRow.Native := DoText(aObject, 'symbol');
  aRow.InstType := DoInstTypeOf(aObject);
  Result := (aRow.ExecId <> '') and (aRow.Native <> '') and
    (aRow.InstType <> '');
  if not Result then
    Exit;
  aRow.OrderId := DoText(aObject, 'orderId');
  aRow.ClientOid := DoText(aObject, 'clientOid');
  aRow.Side := DoText(aObject, 'side');
  aRow.Scope := DoText(aObject, 'tradeScope');
  aRow.Price := DoDecimalOr(DoText(aObject, 'execPrice'),
    TsgcTraderDecimal.Zero);
  aRow.Qty := DoDecimalOr(DoText(aObject, 'execQty'), TsgcTraderDecimal.Zero);
  DoReadFee(aObject, aRow.Fee, aRow.FeeCoin);
  aRow.TimeMs := DoTimeMs(aObject, 'execTime');
  if aRow.TimeMs = 0 then
    aRow.TimeMs := DoTimeMs(aObject, 'updatedTime');
end;

function DoReadPosition(aObject: TJSONObject;
  out aRow: TsgcTraderBitgetPositionRow): Boolean;
begin
  aRow := Default (TsgcTraderBitgetPositionRow);
  aRow.Native := DoText(aObject, 'symbol');
  aRow.InstType := DoInstTypeOf(aObject);
  Result := (aRow.Native <> '') and (aRow.InstType <> '');
  if not Result then
    Exit;
  aRow.PosSide := DoText(aObject, 'posSide');
  aRow.HoldMode := DoText(aObject, 'holdMode');
  aRow.MarginMode := DoText(aObject, 'marginMode');
  aRow.Status := DoText(aObject, 'positionStatus');
  // ... the channel sends size, liqPrice and marginSize; current-position
  // ... total, liquidationPrice and positionBalance
  aRow.Size := DoDecimalOr(DoTextOr(aObject, 'size', 'total'),
    TsgcTraderDecimal.Zero);
  aRow.AvgPrice := DoDecimalOr(DoText(aObject, 'avgPrice'),
    TsgcTraderDecimal.Zero);
  aRow.MarkPrice := DoDecimalOr(DoText(aObject, 'markPrice'),
    TsgcTraderDecimal.Zero);
  aRow.LiqPrice := DoDecimalOr(DoTextOr(aObject, 'liqPrice',
    'liquidationPrice'), TsgcTraderDecimal.Zero);
  aRow.UnrealizedPnL := DoFloat(DoText(aObject, 'unrealisedPnl'));
  aRow.Margin := DoFloat(DoTextOr(aObject, 'marginSize', 'positionBalance'));
  aRow.Leverage := Trunc(DoFloat(DoText(aObject, 'leverage')));
  aRow.UpdateMs := DoTimeMs(aObject, 'updatedTime');
end;

function DoReadBalance(aObject: TJSONObject;
  out aBalance: TsgcTraderBalance): Boolean;
begin
  aBalance := Default (TsgcTraderBalance);
  aBalance.Asset := UpperCase(DoText(aObject, 'coin'));
  Result := aBalance.Asset <> '';
  if not Result then
    Exit;
  aBalance.Free := DoDecimalOr(DoText(aObject, 'available'),
    TsgcTraderDecimal.Zero);
  aBalance.Locked := DoDecimalOr(DoText(aObject, 'locked'),
    TsgcTraderDecimal.Zero);
end;

function sgcTraderBitgetParsePrivate(const aRaw: string;
  out aMsg: TsgcTraderBitgetPrivate): Boolean;
var
  vValue, vData, vItem, vCoins, vCoin: TJSONValue;
  vRoot: TJSONObject;
  vOrder: TsgcTraderBitgetOrderRow;
  vFill: TsgcTraderBitgetFillRow;
  vPosition: TsgcTraderBitgetPositionRow;
  vBalance: TsgcTraderBalance;
begin
  aMsg := Default (TsgcTraderBitgetPrivate);
  Result := False;
  // ... pong is the answer of the text ping
  if (aRaw = '') or (aRaw[1] <> '{') then
    Exit;
  vValue := TJSONObject.ParseJSONValue(aRaw);
  try
    if not(vValue is TJSONObject) then
      Exit;
    vRoot := TJSONObject(vValue);
    aMsg.Event := DoText(vRoot, 'event');
    aMsg.Code := DoText(vRoot, 'code');
    aMsg.Msg := DoText(vRoot, 'msg');
    vItem := vRoot.GetValue('arg');
    if vItem is TJSONObject then
      aMsg.Topic := DoText(TJSONObject(vItem), 'topic');
    if aMsg.Event = 'login' then
      aMsg.Kind := bpkLogin
    else if aMsg.Event = 'subscribe' then
      aMsg.Kind := bpkSubscribe
    else if aMsg.Event = 'error' then
      aMsg.Kind := bpkError
    else if aMsg.Event <> '' then
      aMsg.Kind := bpkOther
    else if aMsg.Topic = 'order' then
      aMsg.Kind := bpkOrder
    else if aMsg.Topic = 'fill' then
      aMsg.Kind := bpkFill
    else if aMsg.Topic = 'position' then
      aMsg.Kind := bpkPosition
    else if aMsg.Topic = 'account' then
      aMsg.Kind := bpkAccount
    else
      aMsg.Kind := bpkOther;
    vData := vRoot.GetValue('data');
    if vData is TJSONArray then
      for vItem in TJSONArray(vData) do
        if vItem is TJSONObject then
          case aMsg.Kind of
            bpkOrder:
              if DoReadOrder(TJSONObject(vItem), vOrder) then
                aMsg.Orders := aMsg.Orders + [vOrder];
            bpkFill:
              if DoReadFill(TJSONObject(vItem), vFill) then
                aMsg.Fills := aMsg.Fills + [vFill];
            bpkPosition:
              if DoReadPosition(TJSONObject(vItem), vPosition) then
                aMsg.Positions := aMsg.Positions + [vPosition];
            bpkAccount:
              begin
                // ... the unified account: one item, its coin list
                vCoins := TJSONObject(vItem).GetValue('coin');
                if vCoins is TJSONArray then
                  for vCoin in TJSONArray(vCoins) do
                    if (vCoin is TJSONObject) and
                      DoReadBalance(TJSONObject(vCoin), vBalance) then
                      aMsg.Balances := aMsg.Balances + [vBalance];
              end;
          end;
    Result := True;
  finally
    vValue.Free;
  end;
end;

function sgcTraderBitgetParseOrderAck(const aBody: string): string;
var
  vRoot: TJSONObject;
  vData: TJSONValue;
begin
  Result := '';
  vRoot := DoParseData(aBody, 'order answer');
  try
    vData := vRoot.GetValue('data');
    if vData is TJSONObject then
      Result := DoText(TJSONObject(vData), 'orderId');
  finally
    vRoot.Free;
  end;
  if Result = '' then
    raise EsgcTraderBitgetVenue.Create('Bitget: the order answer has no ' +
      'orderId');
end;

function sgcTraderBitgetParseOrderList(const aBody: string; out aCursor: string)
  : TArray<TsgcTraderBitgetOrderRow>;
var
  vRoot: TJSONObject;
  vData, vList, vItem: TJSONValue;
  vRow: TsgcTraderBitgetOrderRow;
begin
  Result := nil;
  aCursor := '';
  vRoot := DoParseData(aBody, 'order list');
  try
    vData := vRoot.GetValue('data');
    vList := nil;
    if vData is TJSONObject then
    begin
      vList := TJSONObject(vData).GetValue('list');
      aCursor := DoText(TJSONObject(vData), 'cursor');
    end
    else if vData is TJSONArray then
      vList := vData;
    if vList is TJSONArray then
      for vItem in TJSONArray(vList) do
        if (vItem is TJSONObject) and DoReadOrder(TJSONObject(vItem), vRow) then
          Result := Result + [vRow];
  finally
    vRoot.Free;
  end;
end;

function sgcTraderBitgetParseOrderInfo(const aBody: string;
  out aRow: TsgcTraderBitgetOrderRow): Boolean;
var
  vRoot: TJSONObject;
  vData: TJSONValue;
begin
  aRow := Default (TsgcTraderBitgetOrderRow);
  vRoot := DoParseData(aBody, 'order info');
  try
    vData := vRoot.GetValue('data');
    Result := (vData is TJSONObject) and DoReadOrder(TJSONObject(vData), aRow);
  finally
    vRoot.Free;
  end;
end;

function DoDataList(aRoot: TJSONObject; const aName: string): TJSONArray;
var
  vData, vList: TJSONValue;
begin
  Result := nil;
  vData := aRoot.GetValue('data');
  if vData is TJSONArray then
    Exit(TJSONArray(vData));
  if not(vData is TJSONObject) then
    Exit;
  vList := TJSONObject(vData).GetValue(aName);
  if not(vList is TJSONArray) then
    vList := TJSONObject(vData).GetValue('list');
  if vList is TJSONArray then
    Result := TJSONArray(vList);
end;

function sgcTraderBitgetParsePositions(const aBody: string)
  : TArray<TsgcTraderBitgetPositionRow>;
var
  vRoot: TJSONObject;
  vList: TJSONArray;
  vItem: TJSONValue;
  vRow: TsgcTraderBitgetPositionRow;
begin
  Result := nil;
  vRoot := DoParseData(aBody, 'positions');
  try
    vList := DoDataList(vRoot, 'list');
    if vList <> nil then
      for vItem in vList do
        if (vItem is TJSONObject) and DoReadPosition(TJSONObject(vItem), vRow)
        then
          Result := Result + [vRow];
  finally
    vRoot.Free;
  end;
end;

function sgcTraderBitgetParseAssets(const aBody: string)
  : TArray<TsgcTraderBalance>;
var
  vRoot: TJSONObject;
  vList: TJSONArray;
  vItem: TJSONValue;
  vBalance: TsgcTraderBalance;
begin
  Result := nil;
  vRoot := DoParseData(aBody, 'assets');
  try
    vList := DoDataList(vRoot, 'assets');
    if vList <> nil then
      for vItem in vList do
        if (vItem is TJSONObject) and DoReadBalance(TJSONObject(vItem), vBalance)
        then
          Result := Result + [vBalance];
  finally
    vRoot.Free;
  end;
end;

function sgcTraderBitgetMapOrder(const aRow: TsgcTraderBitgetOrderRow;
  const aMarket: TsgcTraderBitgetMarket; out aOrder: TsgcTraderOrder): Boolean;
begin
  aOrder := Default (TsgcTraderOrder);
  // ... an order of the web or the app may have no clientOid: the venue id
  aOrder.ClientOrderId := aRow.ClientOid;
  if aOrder.ClientOrderId = '' then
    aOrder.ClientOrderId := aRow.OrderId;
  aOrder.ExchangeOrderId := aRow.OrderId;
  aOrder.Symbol := aMarket.Symbol;
  if SameText(aRow.Side, 'sell') then
    aOrder.Side := tsSell
  else
    aOrder.Side := tsBuy;
  if SameText(aRow.OrderType, 'market') then
    aOrder.OrderType := totMarket
  else
    aOrder.OrderType := totLimit;
  if SameText(aRow.Tif, 'ioc') then
    aOrder.TimeInForce := ttfIOC
  else if SameText(aRow.Tif, 'fok') then
    aOrder.TimeInForce := ttfFOK
  else if SameText(aRow.Tif, 'post_only') then
    aOrder.TimeInForce := ttfPostOnly
  else
    aOrder.TimeInForce := ttfGTC;
  if aOrder.OrderType = totLimit then
    aOrder.Price := aRow.Price;
  aOrder.Qty := aRow.Qty;
  aOrder.FilledQty := aRow.FilledQty;
  // ... a spot market buy is sized in the quote coin: its base size is what
  // ... filled
  if not aMarket.Futures and (aOrder.OrderType = totMarket) and
    (aOrder.Side = tsBuy) then
    aOrder.Qty := aRow.FilledQty;
  aOrder.AvgFillPrice := aRow.AvgPrice;
  aOrder.ReduceOnly := aRow.ReduceOnly;
  // ... orderStatus: live (created), new (matching), partially_filled,
  // ... filled, cancelled
  if SameText(aRow.Status, 'live') or SameText(aRow.Status, 'new') then
  begin
    if aRow.FilledQty.Sign > 0 then
      aOrder.Status := tosPartiallyFilled
    else
      aOrder.Status := tosNew;
  end
  else if SameText(aRow.Status, 'partially_filled') then
    aOrder.Status := tosPartiallyFilled
  else if SameText(aRow.Status, 'filled') then
    aOrder.Status := tosFilled
  else if SameText(aRow.Status, 'cancelled') or SameText(aRow.Status, 'canceled')
  then
  begin
    // ... the rest of a market, IOC or FOK order ends as expired
    if (aOrder.OrderType = totMarket) or (aOrder.TimeInForce in [ttfIOC, ttfFOK])
    then
      aOrder.Status := tosExpired
    else
      aOrder.Status := tosCanceled;
  end
  else if SameText(aRow.Status, 'rejected') then
  begin
    aOrder.Status := tosRejected;
    aOrder.RejectReason := 'Bitget: ' + aRow.CancelReason;
  end
  else
    Exit(False);
  aOrder.CreateTime := aRow.CreateMs;
  aOrder.UpdateTime := aRow.UpdateMs;
  Result := aOrder.Qty.Sign > 0;
end;

function sgcTraderBitgetMapFill(const aRow: TsgcTraderBitgetFillRow;
  const aMarket: TsgcTraderBitgetMarket; out aFill: TsgcTraderFill): Boolean;
begin
  aFill := Default (TsgcTraderFill);
  aFill.TradeId := aRow.ExecId;
  aFill.ExchangeOrderId := aRow.OrderId;
  aFill.ClientOrderId := aRow.ClientOid;
  if aFill.ClientOrderId = '' then
    aFill.ClientOrderId := aRow.OrderId;
  aFill.Symbol := aMarket.Symbol;
  if SameText(aRow.Side, 'sell') then
    aFill.Side := tsSell
  else
    aFill.Side := tsBuy;
  aFill.Price := aRow.Price;
  aFill.Qty := aRow.Qty;
  // ... feeDetail fee is the cost in feeCoin (doc examples: positive)
  aFill.Fee := aRow.Fee;
  aFill.FeeAsset := aRow.FeeCoin;
  aFill.IsMaker := SameText(aRow.Scope, 'maker');
  aFill.Time := aRow.TimeMs;
  Result := (aFill.TradeId <> '') and (aFill.Qty.Sign > 0);
end;

function sgcTraderBitgetMapPosition(const aRow: TsgcTraderBitgetPositionRow;
  const aMarket: TsgcTraderBitgetMarket;
  out aPosition: TsgcTraderPosition): Boolean;
begin
  aPosition := Default (TsgcTraderPosition);
  if SameText(aRow.HoldMode, 'hedge_mode') then
    Exit(False);
  aPosition.Symbol := aMarket.Symbol;
  // ... base units (contract size 1), signed by posSide; an ended position
  // ... is flat
  if SameText(aRow.Status, 'ended') then
    aPosition.Qty := TsgcTraderDecimal.Zero
  else if SameText(aRow.PosSide, 'short') then
    aPosition.Qty := aRow.Size.Abs.Negate
  else
    aPosition.Qty := aRow.Size.Abs;
  aPosition.EntryPrice := aRow.AvgPrice;
  aPosition.MarkPrice := aRow.MarkPrice;
  aPosition.LiquidationPrice := aRow.LiqPrice;
  aPosition.UnrealizedPnL := aRow.UnrealizedPnL;
  aPosition.Margin := aRow.Margin;
  aPosition.Leverage := aRow.Leverage;
  if SameText(aRow.MarginMode, 'isolated') then
    aPosition.MarginMode := tmmIsolated
  else
    aPosition.MarginMode := tmmCross;
  aPosition.UpdateTime := aRow.UpdateMs;
  Result := True;
end;

end.
