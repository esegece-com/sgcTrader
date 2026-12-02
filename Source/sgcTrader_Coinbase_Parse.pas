{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Coinbase_Parse;

{$I sgcVer.inc}
{ Coinbase Advanced Trade parse layer, public half: pure functions (no I/O,
  no broker state) for spot products, REST candles, the public WebSocket
  channels (l2_data, market_trades, ticker, candles, heartbeats,
  subscriptions) and the error JSON.
  Docs (fetched 2026-11-26):
  https://docs.cdp.coinbase.com/coinbase-app/advanced-trade-apis/websocket/websocket-overview.md
  https://docs.cdp.coinbase.com/api-reference/advanced-trade-api/websocket/level2.md
  https://docs.cdp.coinbase.com/api-reference/advanced-trade-api/rest-api/public/list-public-products.md
  https://docs.cdp.coinbase.com/api-reference/advanced-trade-api/rest-api/public/get-public-product-candles.md
  Facts of a public capture of 2026-11-27 (QA\Fixtures\Coinbase):
  - sequence_num is ONE counter per connection over every channel and
  product, subscriptions and heartbeats included (976 frames, 0 gaps); a
  new connection starts again at 0. The broker checks it per connection.
  - the l2_data snapshot is the full book (25149 offers for BTC-USD), side
  "bid" or "offer", new_quantity is the absolute size ("0" removes).
  - market_trades side is the MAKER side: 123 of 125 trades at the touch
  traded against the opposite side, so the aggressor is the other side.
  - REST candles are newest first, start and end are inclusive and a
  window of 350 buckets or more is refused (INVALID_ARGUMENT).
  - the candles channel sends 5 minute buckets only.
  - BTC-USDC has alias BTC-USD (one unified book): its market data is
  subscribed and routed through the alias.
  Hot path functions (route, l2, trades, ticker, candles) use the scanner
  and return False on malformed input; the cold path ones (products, REST
  candles) use System.JSON and raise EsgcTraderCoinbase. }

interface

uses
  System.SysUtils, System.Generics.Collections, System.JSON,
  // sgc
  sgcTrader_Decimal, sgcTrader_Types, sgcTrader_OrderBook, sgcTrader_Candles,
  sgcTrader_JSONScan;

const
  CS_SGCTRADER_COINBASE_PRODUCT_MAX = 40;
  { buckets per REST candles request (Coinbase refuses 350 or more) }
  CS_SGCTRADER_COINBASE_CANDLES_PAGE = 300;
  { public fee schedule, lowest tier; the account rates replace them }
  CS_SGCTRADER_COINBASE_MAKER_FEE = '0.006';
  CS_SGCTRADER_COINBASE_TAKER_FEE = '0.012';
  CS_SGCTRADER_COINBASE_CH_HEARTBEATS = 'heartbeats';
  CS_SGCTRADER_COINBASE_CH_LEVEL2 = 'level2';
  CS_SGCTRADER_COINBASE_CH_MARKET_TRADES = 'market_trades';
  CS_SGCTRADER_COINBASE_CH_TICKER = 'ticker';
  CS_SGCTRADER_COINBASE_CH_CANDLES = 'candles';

type
  EsgcTraderCoinbase = class(Exception);

  TsgcTraderCoinbaseChannel = (ccUnknown, ccSubscriptions, ccHeartbeats,
    ccL2Data, ccMarketTrades, ccTicker, ccTickerBatch, ccCandles, ccStatus,
    ccUser, ccFuturesBalanceSummary);

  { route of a WebSocket text: channel, sequence_num, timestamp, the first
    product_id of its events and the error frame (type error) }
  TsgcTraderCoinbaseRoute = record
    Channel: TsgcTraderCoinbaseChannel;
    HasSeq: Boolean;
    Seq: Int64;
    Time: Int64;
    IsError: Boolean;
    ProductLen: Integer;
    ProductChars: array [0 .. CS_SGCTRADER_COINBASE_PRODUCT_MAX - 1] of Char;
    function ProductId: string;
    function ProductIs(const aProductId: string): Boolean;
  end;

  { one unified symbol: ProductId is its product (BTC-USDC), StreamId the
    product its market data comes from (the alias BTC-USD) }
  TsgcTraderCoinbaseMarket = record
    ProductId: string;
    StreamId: string;
    Symbol: string;
    PriceTick: TsgcTraderDecimal;
    LotStep: TsgcTraderDecimal;
    Price: TsgcTraderJSONScanGrid;
    Qty: TsgcTraderJSONScanGrid;
    { aStreamId empty: the product itself }
    function Init(const aInstrument: TsgcTraderInstrument;
      const aStreamId: string): Boolean;
  end;

  TsgcTraderCoinbaseProductInfo = record
    Instrument: TsgcTraderInstrument;
    { product of the unified book, empty when none }
    Alias: string;
    NativeStatus: string;
    function StreamId: string;
  end;

  TsgcTraderCoinbaseSkipped = record
    NotSpot: Integer;
    Venue: Integer;
    Other: Integer;
    function Total: Integer;
  end;

  TsgcTraderCoinbaseError = record
    Error: string;
    Message: string;
  end;

  { l2_data snapshot or update of one product; only the first BidCount and
    AskCount levels are valid, the arrays grow on demand }
  TsgcTraderCoinbaseBook = record
    Seq: Int64;
    Time: Int64;
    IsSnapshot: Boolean;
    Bids: TArray<TsgcTraderBookLevel>;
    Asks: TArray<TsgcTraderBookLevel>;
    BidCount: Integer;
    AskCount: Integer;
    procedure Init(aCapacity: Integer);
    function SeqInfo: TsgcTraderBookSeqInfo;
  end;

function sgcTraderCoinbaseToChannel(const S: string): TsgcTraderCoinbaseChannel;
{ 2026-11-27T07:25:47.415976601Z (or a space instead of the T) to ms UTC }
function sgcTraderCoinbaseIsoToMs(aText: PChar; aLen: Integer; out aMs: Int64)
  : Boolean; overload;
function sgcTraderCoinbaseIsoToMs(const S: string): Int64; overload;
{ the granularity name; False for an interval Coinbase does not have }
function sgcTraderCoinbaseGranularity(aInterval: TsgcTraderInterval;
  out aName: string): Boolean;
function sgcTraderCoinbaseProductToSymbol(const aProductId: string;
  out aSymbol: TsgcTraderSymbol): Boolean;
{ '' for anything but spot }
function sgcTraderCoinbaseSymbolToProduct(const aSymbol
  : TsgcTraderSymbol): string;
{ one channel per frame; no product ids for heartbeats }
function sgcTraderCoinbaseSubscribeFrame(aSubscribe: Boolean;
  const aChannel: string; const aProductIds: array of string): string;
{ start and end (UNIX seconds, both inclusive) of aCount buckets ending
  with the bucket that holds aEndTimeMs }
function sgcTraderCoinbaseCandleWindow(aEndTimeMs: Int64;
  aInterval: TsgcTraderInterval; aCount: Integer;
  out aStart, aEnd: Int64): Boolean;
{ REST error body (error, error_details, message) or WS error frame }
function sgcTraderCoinbaseParseError(const aBody: string;
  out aError: TsgcTraderCoinbaseError): Boolean;
function sgcTraderCoinbaseParseProducts(const aBody, aBrokerId: string;
  var aSkipped: TsgcTraderCoinbaseSkipped)
  : TArray<TsgcTraderCoinbaseProductInfo>;
{ oldest first; Closed when the bucket ended at or before aNowMs }
function sgcTraderCoinbaseParseRestCandles(const aBody: string;
  aInterval: TsgcTraderInterval; aNowMs: Int64): TArray<TsgcTraderCandle>;
function sgcTraderCoinbaseRoute(const aText: string;
  out aRoute: TsgcTraderCoinbaseRoute): Boolean;
{ False when malformed or when an event is of another product than
  aMarket.StreamId }
function sgcTraderCoinbaseParseL2(const aText: string;
  const aMarket: TsgcTraderCoinbaseMarket;
  var aBook: TsgcTraderCoinbaseBook): Boolean;
{ the trades of aMarket.StreamId, oldest first, Side = aggressor }
function sgcTraderCoinbaseParseTrades(const aText: string;
  const aMarket: TsgcTraderCoinbaseMarket; var aTrades: TArray<TsgcTraderTrade>;
  out aCount: Integer): Boolean;
{ True when the frame holds a ticker of aMarket.StreamId (merged into
  aTicker) }
function sgcTraderCoinbaseParseTicker(const aText: string;
  const aMarket: TsgcTraderCoinbaseMarket;
  var aTicker: TsgcTraderTicker): Boolean;
{ the 5 minute candles of aMarket.StreamId, oldest first; Closed when the
  bucket ended at or before the frame timestamp }
function sgcTraderCoinbaseParseCandles(const aText: string;
  const aMarket: TsgcTraderCoinbaseMarket;
  var aCandles: TArray<TsgcTraderCandle>; out aCount: Integer): Boolean;

{ --- private half ---
  REST pages fetched 2026-11-27 (markdown edition):
  https://docs.cdp.coinbase.com/api-reference/advanced-trade-api/rest-api/orders/create-order.md,
  orders/edit-order.md, orders/cancel-order.md, orders/list-orders.md,
  orders/get-order.md, orders/list-fills.md, accounts/list-accounts.md,
  fees/get-transaction-summary.md and websocket/user.md }

type
  { one order of a REST list or of the user channel; Known is False for an
    order type sgcTrader does not handle (twap, bracket, scaled, futures) }
  TsgcTraderCoinbaseOrderUpdate = record
    Order: TsgcTraderOrder;
    ProductId: string;
    TotalFees: TsgcTraderDecimal;
    Known: Boolean;
  end;

  { one item of the batch_cancel results }
  TsgcTraderCoinbaseCancelItem = record
    OrderId: string;
    Success: Boolean;
    FailureReason: string;
  end;

  { a REST list page: has_next and cursor }
  TsgcTraderCoinbasePage = record
    HasNext: Boolean;
    Cursor: string;
  end;

  { the venue status of an order; OPEN with a fill is partially filled }
function sgcTraderCoinbaseOrderStatus(const aStatus: string; aFilled: Boolean)
  : TsgcTraderOrderStatus;
{ POST /orders: True and the order id when success is true; False and the
  error_response (new_order_failure_reason or error, message,
  error_details) otherwise; raises for a malformed body }
function sgcTraderCoinbaseParseCreateAck(const aBody: string;
  out aOrderId: string; out aError: TsgcTraderCoinbaseError): Boolean;
{ POST /orders/edit: True when success is true, else the first
  edit_failure_reason (or preview_failure_reason) in aReason }
function sgcTraderCoinbaseParseEditAck(const aBody: string;
  out aReason: string): Boolean;
{ POST /orders/batch_cancel results }
function sgcTraderCoinbaseParseCancel(const aBody: string;
  out aItems: TArray<TsgcTraderCoinbaseCancelItem>): Boolean;
{ a cancel failure that means the order is not open any more (unknown,
  fully filled, or a cancel already placed): reconcile, do not reject }
function sgcTraderCoinbaseCancelIsFinal(const aReason: string): Boolean;
{ GET /orders/historical/batch (orders) or /orders/historical/ORDER_ID
  (order) }
function sgcTraderCoinbaseParseRestOrders(const aBody: string;
  out aOrders: TArray<TsgcTraderCoinbaseOrderUpdate>;
  out aPage: TsgcTraderCoinbasePage): Boolean;
{ user channel: the orders of every event, aSnapshot True when an event
  is the snapshot }
function sgcTraderCoinbaseParseUser(const aText: string;
  out aOrders: TArray<TsgcTraderCoinbaseOrderUpdate>;
  out aSnapshot: Boolean): Boolean;
{ GET /orders/historical/fills: commission as the fee, charged in the quote
  asset of the product }
function sgcTraderCoinbaseParseFills(const aBody: string;
  out aFills: TArray<TsgcTraderFill>;
  out aPage: TsgcTraderCoinbasePage): Boolean;
{ GET /accounts: available_balance as Free, hold as Locked }
function sgcTraderCoinbaseParseAccounts(const aBody: string;
  out aBalances: TArray<TsgcTraderBalance>;
  out aPage: TsgcTraderCoinbasePage): Boolean;
{ GET /transaction_summary: fee_tier maker_fee_rate and taker_fee_rate }
function sgcTraderCoinbaseParseFeeTier(const aBody: string;
  out aMaker, aTaker: TsgcTraderDecimal): Boolean;
{ True when the subscriptions frame lists aChannel }
function sgcTraderCoinbaseSubscribed(const aText, aChannel: string): Boolean;

implementation

{ helpers }

function DoDaysFromCivil(y, m, d: Integer): Int64;
var
  vEra, vYoe, vDoy, vDoe: Int64;
begin
  if m <= 2 then
    Dec(y);
  if y >= 0 then
    vEra := y div 400
  else
    vEra := (y - 399) div 400;
  vYoe := y - vEra * 400;
  if m > 2 then
    vDoy := (153 * (m - 3) + 2) div 5 + d - 1
  else
    vDoy := (153 * (m + 9) + 2) div 5 + d - 1;
  vDoe := vYoe * 365 + vYoe div 4 - vYoe div 100 + vDoy;
  Result := vEra * 146097 + vDoe - 719468;
end;

function DoDigits(aText: PChar; aLen: Integer; out aValue: Integer): Boolean;
var
  i: Integer;
begin
  aValue := 0;
  for i := 0 to aLen - 1 do
  begin
    if (aText[i] < '0') or (aText[i] > '9') then
      Exit(False);
    aValue := aValue * 10 + Ord(aText[i]) - Ord('0');
  end;
  Result := aLen > 0;
end;

function sgcTraderCoinbaseIsoToMs(aText: PChar; aLen: Integer;
  out aMs: Int64): Boolean;
var
  y, mo, d, h, mi, S, vMs, vDigits, i: Integer;
begin
  Result := False;
  aMs := 0;
  if (aText = nil) or (aLen < 19) then
    Exit;
  if (aText[4] <> '-') or (aText[7] <> '-') or
    not((aText[10] = 'T') or (aText[10] = ' ')) or (aText[13] <> ':') or
    (aText[16] <> ':') then
    Exit;
  if not(DoDigits(aText, 4, y) and DoDigits(@aText[5], 2, mo) and
    DoDigits(@aText[8], 2, d) and DoDigits(@aText[11], 2, h) and
    DoDigits(@aText[14], 2, mi) and DoDigits(@aText[17], 2, S)) then
    Exit;
  if (mo < 1) or (mo > 12) or (d < 1) or (d > 31) or (h > 23) or (mi > 59) or
    (S > 60) then
    Exit;
  vMs := 0;
  if (aLen > 20) and (aText[19] = '.') then
  begin
    vDigits := 0;
    i := 20;
    while (i < aLen) and (aText[i] >= '0') and (aText[i] <= '9') do
    begin
      if vDigits < 3 then
      begin
        vMs := vMs * 10 + Ord(aText[i]) - Ord('0');
        Inc(vDigits);
      end;
      Inc(i);
    end;
    while vDigits < 3 do
    begin
      vMs := vMs * 10;
      Inc(vDigits);
    end;
  end;
  aMs := ((DoDaysFromCivil(y, mo, d) * 24 + h) * 60 + mi) * 60 + S;
  aMs := aMs * 1000 + vMs;
  Result := True;
end;

function sgcTraderCoinbaseIsoToMs(const S: string): Int64;
begin
  if not sgcTraderCoinbaseIsoToMs(PChar(S), Length(S), Result) then
    Result := 0;
end;

function DoChannelOf(const aName: TsgcTraderJSONScanRange)
  : TsgcTraderCoinbaseChannel;
begin
  if aName.Match('l2_data') then
    Result := ccL2Data
  else if aName.Match('market_trades') then
    Result := ccMarketTrades
  else if aName.Match('ticker') then
    Result := ccTicker
  else if aName.Match('heartbeats') then
    Result := ccHeartbeats
  else if aName.Match('candles') then
    Result := ccCandles
  else if aName.Match('subscriptions') then
    Result := ccSubscriptions
  else if aName.Match('ticker_batch') then
    Result := ccTickerBatch
  else if aName.Match('status') then
    Result := ccStatus
  else if aName.Match('user') then
    Result := ccUser
  else if aName.Match('futures_balance_summary') then
    Result := ccFuturesBalanceSummary
  else
    Result := ccUnknown;
end;

function sgcTraderCoinbaseToChannel(const S: string): TsgcTraderCoinbaseChannel;
var
  vRange: TsgcTraderJSONScanRange;
begin
  vRange.Text := PChar(S);
  vRange.Len := Length(S);
  vRange.Escaped := False;
  Result := DoChannelOf(vRange);
end;

function sgcTraderCoinbaseGranularity(aInterval: TsgcTraderInterval;
  out aName: string): Boolean;
begin
  Result := True;
  case aInterval of
    ti1m:
      aName := 'ONE_MINUTE';
    ti5m:
      aName := 'FIVE_MINUTE';
    ti15m:
      aName := 'FIFTEEN_MINUTE';
    ti30m:
      aName := 'THIRTY_MINUTE';
    ti1h:
      aName := 'ONE_HOUR';
    ti2h:
      aName := 'TWO_HOUR';
    ti4h:
      aName := 'FOUR_HOUR';
    ti6h:
      aName := 'SIX_HOUR';
    ti1d:
      aName := 'ONE_DAY';
  else
    begin
      aName := '';
      Result := False;
    end;
  end;
end;

function sgcTraderCoinbaseProductToSymbol(const aProductId: string;
  out aSymbol: TsgcTraderSymbol): Boolean;
var
  i: Integer;
begin
  aSymbol := Default (TsgcTraderSymbol);
  i := Pos('-', aProductId);
  Result := (i > 1) and (i < Length(aProductId)) and
    (Pos('-', Copy(aProductId, i + 1, MaxInt)) = 0) and
    TsgcTraderSymbol.TryParse(Copy(aProductId, 1, i - 1) + '/' +
    Copy(aProductId, i + 1, MaxInt), aSymbol) and (aSymbol.Kind = tmkSpot);
end;

function sgcTraderCoinbaseSymbolToProduct(const aSymbol
  : TsgcTraderSymbol): string;
begin
  if (aSymbol.Kind = tmkSpot) and (aSymbol.Base <> '') and (aSymbol.Quote <> '')
  then
    Result := aSymbol.Base + '-' + aSymbol.Quote
  else
    Result := '';
end;

function sgcTraderCoinbaseSubscribeFrame(aSubscribe: Boolean;
  const aChannel: string; const aProductIds: array of string): string;
var
  i: Integer;
begin
  if aSubscribe then
    Result := '{"type":"subscribe","channel":"' + aChannel + '"'
  else
    Result := '{"type":"unsubscribe","channel":"' + aChannel + '"';
  if Length(aProductIds) > 0 then
  begin
    Result := Result + ',"product_ids":[';
    for i := 0 to High(aProductIds) do
    begin
      if i > 0 then
        Result := Result + ',';
      Result := Result + '"' + aProductIds[i] + '"';
    end;
    Result := Result + ']';
  end;
  Result := Result + '}';
end;

function sgcTraderCoinbaseCandleWindow(aEndTimeMs: Int64;
  aInterval: TsgcTraderInterval; aCount: Integer;
  out aStart, aEnd: Int64): Boolean;
var
  vSec: Int64;
begin
  aStart := 0;
  aEnd := 0;
  vSec := sgcTraderIntervalMs(aInterval) div 1000;
  Result := (vSec > 0) and (aCount > 0) and
    (aCount <= CS_SGCTRADER_COINBASE_CANDLES_PAGE) and (aEndTimeMs > 0);
  if not Result then
    Exit;
  aEnd := aEndTimeMs div 1000;
  aEnd := aEnd - aEnd mod vSec;
  aStart := aEnd - (aCount - 1) * vSec;
end;

{ System.JSON helpers (cold path) }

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

function DoBoolOpt(aObject: TJSONObject; const aName: string): Boolean;
var
  vValue: TJSONValue;
begin
  vValue := aObject.GetValue(aName);
  Result := (vValue is TJSONBool) and TJSONBool(vValue).AsBoolean;
end;

{ exact decimal of an optional string field: zero when absent, False when
  it is not a valid decimal }
function DoDecTry(aObject: TJSONObject; const aName: string;
  out aValue: TsgcTraderDecimal): Boolean;
var
  vText: string;
begin
  vText := DoStrOpt(aObject, aName, '');
  aValue := TsgcTraderDecimal.Zero;
  Result := (vText = '') or TsgcTraderDecimal.TryParse(vText, aValue);
end;

function DoDoubleOf(aObject: TJSONObject; const aName: string): Double;
var
  vText: string;
begin
  vText := DoStrOpt(aObject, aName, '');
  if (vText = '') or not sgcTraderJSONScanToDouble(PChar(vText), Length(vText),
    Result) then
    raise EsgcTraderCoinbase.CreateFmt('"%s": invalid number "%s"',
      [aName, vText]);
end;

{ TsgcTraderCoinbaseRoute }

function TsgcTraderCoinbaseRoute.ProductId: string;
begin
  SetString(Result, PChar(@ProductChars[0]), ProductLen);
end;

function TsgcTraderCoinbaseRoute.ProductIs(const aProductId: string): Boolean;
var
  i: Integer;
begin
  Result := Length(aProductId) = ProductLen;
  if Result then
    for i := 1 to ProductLen do
      if ProductChars[i - 1] <> aProductId[i] then
        Exit(False);
end;

{ TsgcTraderCoinbaseMarket }

function TsgcTraderCoinbaseMarket.Init(const aInstrument: TsgcTraderInstrument;
  const aStreamId: string): Boolean;
begin
  Self := Default (TsgcTraderCoinbaseMarket);
  Result := False;
  if aInstrument.NativeSymbol = '' then
    Exit;
  ProductId := aInstrument.NativeSymbol;
  StreamId := aStreamId;
  if StreamId = '' then
    StreamId := ProductId;
  Symbol := aInstrument.Symbol.ToString;
  PriceTick := aInstrument.PriceTick;
  LotStep := aInstrument.LotStep;
  Result := (PriceTick.Sign > 0) and (LotStep.Sign > 0) and
    Price.Init(PriceTick) and Qty.Init(LotStep);
end;

{ TsgcTraderCoinbaseProductInfo }

function TsgcTraderCoinbaseProductInfo.StreamId: string;
begin
  if Alias <> '' then
    Result := Alias
  else
    Result := Instrument.NativeSymbol;
end;

{ TsgcTraderCoinbaseSkipped }

function TsgcTraderCoinbaseSkipped.Total: Integer;
begin
  Result := NotSpot + Venue + Other;
end;

{ TsgcTraderCoinbaseBook }

procedure TsgcTraderCoinbaseBook.Init(aCapacity: Integer);
begin
  Seq := 0;
  Time := 0;
  IsSnapshot := False;
  SetLength(Bids, aCapacity);
  SetLength(Asks, aCapacity);
  BidCount := 0;
  AskCount := 0;
end;

function TsgcTraderCoinbaseBook.SeqInfo: TsgcTraderBookSeqInfo;
begin
  Result := Default (TsgcTraderBookSeqInfo);
  // ... the connection sequence: the adapter checks it, the book (bspNone)
  // ... only stores it
  Result.Seq := Seq;
  Result.LastId := Seq;
  Result.IsSnapshot := IsSnapshot;
  Result.EventTime := Time;
end;

{ errors }

function sgcTraderCoinbaseParseError(const aBody: string;
  out aError: TsgcTraderCoinbaseError): Boolean;
var
  vRoot: TJSONValue;
  vObject: TJSONObject;
begin
  Result := False;
  aError := Default (TsgcTraderCoinbaseError);
  vRoot := TJSONValue.ParseJSONValue(aBody, True);
  if vRoot = nil then
    Exit;
  try
    if not(vRoot is TJSONObject) then
      Exit;
    vObject := TJSONObject(vRoot);
    aError.Error := DoStrOpt(vObject, 'error', '');
    if (aError.Error = '') and (DoStrOpt(vObject, 'type', '') = 'error') then
      aError.Error := 'error';
    if aError.Error = '' then
      Exit;
    aError.Message := DoStrOpt(vObject, 'message', '');
    if aError.Message = '' then
      aError.Message := DoStrOpt(vObject, 'error_details', '');
    Result := True;
  finally
    vRoot.Free;
  end;
end;

{ products }

function DoProductOf(aObject: TJSONObject; const aBrokerId: string;
  var aSkipped: TsgcTraderCoinbaseSkipped;
  out aInfo: TsgcTraderCoinbaseProductInfo): Boolean;
var
  vId, vBase, vQuote, vVenue: string;
  vSymbol: TsgcTraderSymbol;
  vTick, vLot, vMinQty, vMaxQty, vMinNotional: TsgcTraderDecimal;
begin
  Result := False;
  aInfo := Default (TsgcTraderCoinbaseProductInfo);
  if DoStrOpt(aObject, 'product_type', '') <> 'SPOT' then
  begin
    Inc(aSkipped.NotSpot);
    Exit;
  end;
  vVenue := DoStrOpt(aObject, 'product_venue', '');
  if (vVenue <> '') and (vVenue <> 'CBE') then
  begin
    Inc(aSkipped.Venue);
    Exit;
  end;
  vId := DoStrOpt(aObject, 'product_id', '');
  vBase := DoStrOpt(aObject, 'base_currency_id', '');
  vQuote := DoStrOpt(aObject, 'quote_currency_id', '');
  if (vBase = '') or (vQuote = '') or (vId <> vBase + '-' + vQuote) or
    not sgcTraderCoinbaseProductToSymbol(vId, vSymbol) then
  begin
    Inc(aSkipped.Other);
    Exit;
  end;
  // ... price_increment is the price tick (quote_increment the step of a
  // ... quote sized order), both are the same on every product seen
  if not(DoDecTry(aObject, 'price_increment', vTick) and DoDecTry(aObject,
    'base_increment', vLot) and DoDecTry(aObject, 'base_min_size', vMinQty) and
    DoDecTry(aObject, 'quote_min_size', vMinNotional)) then
  begin
    Inc(aSkipped.Other);
    Exit;
  end;
  if vTick.IsZero and not DoDecTry(aObject, 'quote_increment', vTick) then
    vTick := TsgcTraderDecimal.Zero;
  if not DoDecTry(aObject, 'base_max_size', vMaxQty) then
    vMaxQty := TsgcTraderDecimal.Zero;
  aInfo.Alias := DoStrOpt(aObject, 'alias', '');
  aInfo.NativeStatus := DoStrOpt(aObject, 'status', '');
  aInfo.Instrument.BrokerId := aBrokerId;
  aInfo.Instrument.Symbol := vSymbol;
  aInfo.Instrument.NativeSymbol := vId;
  aInfo.Instrument.Kind := tmkSpot;
  aInfo.Instrument.PriceTick := vTick;
  aInfo.Instrument.LotStep := vLot;
  aInfo.Instrument.MinQty := vMinQty;
  aInfo.Instrument.MaxQty := vMaxQty;
  aInfo.Instrument.MinNotional := vMinNotional;
  aInfo.Instrument.ContractSize := TsgcTraderDecimal.Create(1);
  sgcTraderSetFees(aInfo.Instrument,
    TsgcTraderDecimal.Parse(CS_SGCTRADER_COINBASE_MAKER_FEE),
    TsgcTraderDecimal.Parse(CS_SGCTRADER_COINBASE_TAKER_FEE), True);
  if SameText(aInfo.NativeStatus, 'delisted') then
    aInfo.Instrument.Status := tisDelisted
  else if (not SameText(aInfo.NativeStatus, 'online')) or
    DoBoolOpt(aObject, 'trading_disabled') or DoBoolOpt(aObject, 'is_disabled')
    or DoBoolOpt(aObject, 'cancel_only') or DoBoolOpt(aObject, 'view_only') or
    (vTick.Sign <= 0) or (vLot.Sign <= 0) then
    aInfo.Instrument.Status := tisHalted
  else
    aInfo.Instrument.Status := tisTrading;
  Result := True;
end;

function sgcTraderCoinbaseParseProducts(const aBody, aBrokerId: string;
  var aSkipped: TsgcTraderCoinbaseSkipped)
  : TArray<TsgcTraderCoinbaseProductInfo>;
var
  vRoot, vList, vItem: TJSONValue;
  vInfo: TsgcTraderCoinbaseProductInfo;
  vCount: Integer;
begin
  Result := nil;
  vRoot := TJSONValue.ParseJSONValue(aBody, True);
  if vRoot = nil then
    raise EsgcTraderCoinbase.Create('products: invalid JSON');
  try
    if not(vRoot is TJSONObject) then
      raise EsgcTraderCoinbase.Create('products: object expected');
    vList := TJSONObject(vRoot).GetValue('products');
    if not(vList is TJSONArray) then
      raise EsgcTraderCoinbase.Create('products: "products" missing');
    SetLength(Result, TJSONArray(vList).Count);
    vCount := 0;
    for vItem in TJSONArray(vList) do
    begin
      if not(vItem is TJSONObject) then
      begin
        Inc(aSkipped.Other);
        Continue;
      end;
      if DoProductOf(TJSONObject(vItem), aBrokerId, aSkipped, vInfo) then
      begin
        Result[vCount] := vInfo;
        Inc(vCount);
      end;
    end;
    SetLength(Result, vCount);
  finally
    vRoot.Free;
  end;
end;

procedure DoSortCandles(var aCandles: array of TsgcTraderCandle;
  aCount: Integer);
var
  i, j: Integer;
  vCandle: TsgcTraderCandle;
begin
  for i := 1 to aCount - 1 do
  begin
    vCandle := aCandles[i];
    j := i - 1;
    while (j >= 0) and (aCandles[j].OpenTime > vCandle.OpenTime) do
    begin
      aCandles[j + 1] := aCandles[j];
      Dec(j);
    end;
    aCandles[j + 1] := vCandle;
  end;
end;

function sgcTraderCoinbaseParseRestCandles(const aBody: string;
  aInterval: TsgcTraderInterval; aNowMs: Int64): TArray<TsgcTraderCandle>;
var
  vRoot, vList, vItem: TJSONValue;
  vObject: TJSONObject;
  vStart: Int64;
  vCount: Integer;
begin
  Result := nil;
  vRoot := TJSONValue.ParseJSONValue(aBody, True);
  if vRoot = nil then
    raise EsgcTraderCoinbase.Create('candles: invalid JSON');
  try
    if not(vRoot is TJSONObject) then
      raise EsgcTraderCoinbase.Create('candles: object expected');
    vList := TJSONObject(vRoot).GetValue('candles');
    if not(vList is TJSONArray) then
      raise EsgcTraderCoinbase.Create('candles: "candles" missing');
    SetLength(Result, TJSONArray(vList).Count);
    vCount := 0;
    for vItem in TJSONArray(vList) do
    begin
      if not(vItem is TJSONObject) then
        raise EsgcTraderCoinbase.Create('candles: object expected');
      vObject := TJSONObject(vItem);
      if not TryStrToInt64(DoStrOpt(vObject, 'start', ''), vStart) then
        raise EsgcTraderCoinbase.Create('candles: invalid "start"');
      Result[vCount] := Default (TsgcTraderCandle);
      Result[vCount].OpenTime := vStart * 1000;
      Result[vCount].Open := DoDoubleOf(vObject, 'open');
      Result[vCount].High := DoDoubleOf(vObject, 'high');
      Result[vCount].Low := DoDoubleOf(vObject, 'low');
      Result[vCount].Close := DoDoubleOf(vObject, 'close');
      Result[vCount].Volume := DoDoubleOf(vObject, 'volume');
      Result[vCount].Closed := Result[vCount].OpenTime +
        sgcTraderIntervalMs(aInterval) <= aNowMs;
      Inc(vCount);
    end;
    SetLength(Result, vCount);
    // ... newest first on the wire
    DoSortCandles(Result, vCount);
  finally
    vRoot.Free;
  end;
end;

{ scanner (hot path) }

procedure DoCopyProduct(const aText: TsgcTraderJSONScanRange;
  var aRoute: TsgcTraderCoinbaseRoute);
begin
  if (aRoute.ProductLen = 0) and (not aText.Escaped) and (aText.Len > 0) and
    (aText.Len <= CS_SGCTRADER_COINBASE_PRODUCT_MAX) then
  begin
    Move(aText.Text^, aRoute.ProductChars[0], aText.Len * SizeOf(Char));
    aRoute.ProductLen := aText.Len;
  end;
end;

{ a root member other than "events": timestamp and sequence_num }
function DoRootMember(var aScan: TsgcTraderJSONScan;
  const aKey: TsgcTraderJSONScanRange; var aTime, aSeq: Int64): Boolean;
var
  vText: TsgcTraderJSONScanRange;
begin
  if aKey.Match('timestamp') then
  begin
    Result := aScan.ReadString(vText);
    if Result and not sgcTraderCoinbaseIsoToMs(vText.Text, vText.Len, aTime)
    then
      aTime := 0;
  end
  else if aKey.Match('sequence_num') then
    Result := aScan.ReadInt64(aSeq)
  else
    Result := aScan.SkipValue;
end;

{ product_id of the first item of trades, tickers or candles }
function DoRouteItems(var aScan: TsgcTraderJSONScan;
  var aRoute: TsgcTraderCoinbaseRoute): Boolean;
var
  vFirst, vMember: Boolean;
  vKey, vText: TsgcTraderJSONScanRange;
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
    if aRoute.ProductLen > 0 then
    begin
      if not aScan.SkipValue then
        Exit;
      Continue;
    end;
    if not aScan.BeginObject then
      Exit;
    vMember := True;
    repeat
      case aScan.NextMember(vMember, vKey) of
        jssError:
          Exit;
        jssEnd:
          Break;
      end;
      if vKey.Match('product_id') then
      begin
        if not aScan.ReadString(vText) then
          Exit;
        DoCopyProduct(vText, aRoute);
      end
      else if not aScan.SkipValue then
        Exit;
    until False;
  until False;
  Result := True;
end;

function DoRouteEvents(var aScan: TsgcTraderJSONScan;
  var aRoute: TsgcTraderCoinbaseRoute): Boolean;
var
  vFirst, vMember, vOK: Boolean;
  vKey, vText: TsgcTraderJSONScanRange;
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
    if not aScan.BeginObject then
      Exit;
    vMember := True;
    repeat
      case aScan.NextMember(vMember, vKey) of
        jssError:
          Exit;
        jssEnd:
          Break;
      end;
      if vKey.Match('product_id') then
      begin
        vOK := aScan.ReadString(vText);
        if vOK then
          DoCopyProduct(vText, aRoute);
      end
      else if vKey.Match('trades') or vKey.Match('tickers') or
        vKey.Match('candles') then
        vOK := DoRouteItems(aScan, aRoute)
      else
        vOK := aScan.SkipValue;
      if not vOK then
        Exit;
    until False;
  until False;
  Result := True;
end;

function sgcTraderCoinbaseRoute(const aText: string;
  out aRoute: TsgcTraderCoinbaseRoute): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey, vText: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
begin
  Result := False;
  aRoute.Channel := ccUnknown;
  aRoute.HasSeq := False;
  aRoute.Seq := 0;
  aRoute.Time := 0;
  aRoute.IsError := False;
  aRoute.ProductLen := 0;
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
    if vKey.Match('channel') then
    begin
      vOK := vScan.ReadString(vText);
      if vOK then
        aRoute.Channel := DoChannelOf(vText);
    end
    else if vKey.Match('sequence_num') then
    begin
      vOK := vScan.ReadInt64(aRoute.Seq);
      aRoute.HasSeq := vOK;
    end
    else if vKey.Match('timestamp') then
    begin
      vOK := vScan.ReadString(vText);
      if vOK and not sgcTraderCoinbaseIsoToMs(vText.Text, vText.Len, aRoute.Time)
      then
        aRoute.Time := 0;
    end
    else if vKey.Match('type') then
    begin
      vOK := vScan.ReadString(vText);
      if vOK and vText.Match('error') then
        aRoute.IsError := True;
    end
    else if vKey.Match('events') then
      vOK := DoRouteEvents(vScan, aRoute)
    else
      vOK := vScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := vScan.Finish;
end;

{ l2_data }

function DoScanLevel(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderCoinbaseMarket;
  var aBook: TsgcTraderCoinbaseBook): Boolean;
var
  vKey, vText: TsgcTraderJSONScanRange;
  vFirst, vOK, vBid, vSide, vPrice, vQty: Boolean;
  vLevel: TsgcTraderBookLevel;
begin
  Result := False;
  vBid := False;
  vSide := False;
  vPrice := False;
  vQty := False;
  vLevel.PriceTicks := 0;
  vLevel.QtyLots := 0;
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
    if vKey.Match('side') then
    begin
      vOK := aScan.ReadString(vText);
      if vOK then
      begin
        vSide := True;
        if vText.Match('bid') then
          vBid := True
        else if not vText.Match('offer') then
          vOK := False;
      end;
    end
    else if vKey.Match('price_level') then
    begin
      vOK := aScan.ReadText(vText) and vText.TryToTicks(aMarket.Price,
        vLevel.PriceTicks);
      vPrice := vOK;
    end
    else if vKey.Match('new_quantity') then
    begin
      vOK := aScan.ReadText(vText) and vText.TryToTicks(aMarket.Qty,
        vLevel.QtyLots);
      vQty := vOK;
    end
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  if not(vSide and vPrice and vQty) then
    Exit;
  if vBid then
  begin
    if aBook.BidCount >= Length(aBook.Bids) then
      SetLength(aBook.Bids, aBook.BidCount * 2 + 64);
    aBook.Bids[aBook.BidCount] := vLevel;
    Inc(aBook.BidCount);
  end
  else
  begin
    if aBook.AskCount >= Length(aBook.Asks) then
      SetLength(aBook.Asks, aBook.AskCount * 2 + 64);
    aBook.Asks[aBook.AskCount] := vLevel;
    Inc(aBook.AskCount);
  end;
  Result := True;
end;

function DoScanL2Event(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderCoinbaseMarket;
  var aBook: TsgcTraderCoinbaseBook): Boolean;
var
  vKey, vText: TsgcTraderJSONScanRange;
  vFirst, vElement, vOK, vMatch: Boolean;
begin
  Result := False;
  vMatch := False;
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
    if vKey.Match('type') then
    begin
      vOK := aScan.ReadString(vText);
      if vOK and vText.Match('snapshot') then
        aBook.IsSnapshot := True;
    end
    else if vKey.Match('product_id') then
    begin
      vOK := aScan.ReadString(vText) and vText.Match(aMarket.StreamId);
      vMatch := vOK;
    end
    else if vKey.Match('updates') then
    begin
      vOK := aScan.BeginArray;
      if vOK then
      begin
        vElement := True;
        repeat
          case aScan.NextElement(vElement) of
            jssError:
              Exit;
            jssEnd:
              Break;
          end;
          if not DoScanLevel(aScan, aMarket, aBook) then
            Exit;
        until False;
      end;
    end
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := vMatch;
end;

function sgcTraderCoinbaseParseL2(const aText: string;
  const aMarket: TsgcTraderCoinbaseMarket;
  var aBook: TsgcTraderCoinbaseBook): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey: TsgcTraderJSONScanRange;
  vFirst, vElement, vOK: Boolean;
  vEvents: Integer;
begin
  Result := False;
  aBook.Seq := 0;
  aBook.Time := 0;
  aBook.IsSnapshot := False;
  aBook.BidCount := 0;
  aBook.AskCount := 0;
  vEvents := 0;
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
    if vKey.Match('events') then
    begin
      vOK := vScan.BeginArray;
      if vOK then
      begin
        vElement := True;
        repeat
          case vScan.NextElement(vElement) of
            jssError:
              Exit;
            jssEnd:
              Break;
          end;
          if not DoScanL2Event(vScan, aMarket, aBook) then
            Exit;
          Inc(vEvents);
        until False;
      end;
    end
    else
      vOK := DoRootMember(vScan, vKey, aBook.Time, aBook.Seq);
    if not vOK then
      Exit;
  until False;
  Result := vScan.Finish and (vEvents > 0);
end;

{ market_trades }

function DoScanTrade(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderCoinbaseMarket; var aTrade: TsgcTraderTrade;
  out aMatch: Boolean): Boolean;
var
  vKey, vText: TsgcTraderJSONScanRange;
  vFirst, vOK, vSide, vPrice, vQty: Boolean;
  vPriceText, vQtyText: TsgcTraderJSONScanRange;
  vTicks: Int64;
begin
  Result := False;
  aMatch := False;
  vSide := False;
  vPrice := False;
  vQty := False;
  aTrade := Default (TsgcTraderTrade);
  vPriceText := Default (TsgcTraderJSONScanRange);
  vQtyText := Default (TsgcTraderJSONScanRange);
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
    if vKey.Match('product_id') then
    begin
      vOK := aScan.ReadString(vText);
      aMatch := vOK and vText.Match(aMarket.StreamId);
    end
    else if vKey.Match('trade_id') then
    begin
      vOK := aScan.ReadText(vText);
      if vOK then
        aTrade.TradeId := vText.ToString;
    end
    else if vKey.Match('price') then
    begin
      vOK := aScan.ReadText(vPriceText);
      vPrice := vOK;
    end
    else if vKey.Match('size') then
    begin
      vOK := aScan.ReadText(vQtyText);
      vQty := vOK;
    end
    else if vKey.Match('side') then
    begin
      vOK := aScan.ReadString(vText);
      if vOK then
      begin
        vSide := True;
        // ... the maker side on the wire: the aggressor is the other one
        if vText.Match('BUY') then
          aTrade.Side := tsSell
        else if vText.Match('SELL') then
          aTrade.Side := tsBuy
        else
          vOK := False;
      end;
    end
    else if vKey.Match('time') then
    begin
      vOK := aScan.ReadString(vText);
      if vOK and not sgcTraderCoinbaseIsoToMs(vText.Text, vText.Len, aTrade.Time)
      then
        aTrade.Time := 0;
    end
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  if not(vSide and vPrice and vQty) then
    Exit;
  // ... the grids apply only to the trades of this market
  if aMatch then
  begin
    if not vPriceText.TryToTicks(aMarket.Price, vTicks) then
      Exit;
    aTrade.Price := TsgcTraderDecimal.FromTicks(vTicks, aMarket.PriceTick);
    if not vQtyText.TryToTicks(aMarket.Qty, vTicks) then
      Exit;
    aTrade.Qty := TsgcTraderDecimal.FromTicks(vTicks, aMarket.LotStep);
  end;
  Result := True;
end;

{ walks the root of aText and calls the item scanner of aKind on every item
  of events[].<aList>; aTime is the root timestamp }
type
  TDoItemKind = (dikTrade, dikTicker, dikCandle);

function DoScanTicker(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderCoinbaseMarket; var aTicker: TsgcTraderTicker;
  out aMatch: Boolean): Boolean;
var
  vKey, vText: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
  vTicker: TsgcTraderTicker;
  vValue: Double;
begin
  Result := False;
  aMatch := False;
  vTicker := aTicker;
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
    if vKey.Match('product_id') then
    begin
      vOK := aScan.ReadString(vText);
      aMatch := vOK and vText.Match(aMarket.StreamId);
    end
    else if vKey.Match('price') or vKey.Match('best_bid') or
      vKey.Match('best_ask') or vKey.Match('best_bid_quantity') or
      vKey.Match('best_ask_quantity') or vKey.Match('high_24_h') or
      vKey.Match('low_24_h') or vKey.Match('volume_24_h') or
      vKey.Match('price_percent_chg_24_h') then
    begin
      vOK := aScan.ReadText(vText);
      // ... an empty value keeps the stored one
      if vOK and (vText.Len > 0) then
      begin
        vOK := vText.TryToDouble(vValue);
        if vOK then
        begin
          if vKey.Match('price') then
            vTicker.Last := vValue
          else if vKey.Match('best_bid') then
            vTicker.Bid := vValue
          else if vKey.Match('best_ask') then
            vTicker.Ask := vValue
          else if vKey.Match('best_bid_quantity') then
            vTicker.BidQty := vValue
          else if vKey.Match('best_ask_quantity') then
            vTicker.AskQty := vValue
          else if vKey.Match('high_24_h') then
            vTicker.High24h := vValue
          else if vKey.Match('low_24_h') then
            vTicker.Low24h := vValue
          else if vKey.Match('volume_24_h') then
            vTicker.Volume24h := vValue
          else
            vTicker.Change24hPct := vValue;
        end;
      end;
    end
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  if aMatch then
    aTicker := vTicker;
  Result := True;
end;

function DoScanCandle(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderCoinbaseMarket; out aCandle: TsgcTraderCandle;
  out aMatch: Boolean): Boolean;
var
  vKey, vText: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
  vFields: Integer;
begin
  Result := False;
  aMatch := False;
  aCandle := Default (TsgcTraderCandle);
  vFields := 0;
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
    if vKey.Match('product_id') then
    begin
      vOK := aScan.ReadString(vText);
      aMatch := vOK and vText.Match(aMarket.StreamId);
    end
    else if vKey.Match('start') then
    begin
      vOK := aScan.ReadText(vText) and vText.TryToInt64(aCandle.OpenTime);
      aCandle.OpenTime := aCandle.OpenTime * 1000;
      Inc(vFields);
    end
    else if vKey.Match('open') then
    begin
      vOK := aScan.ReadText(vText) and vText.TryToDouble(aCandle.Open);
      Inc(vFields);
    end
    else if vKey.Match('high') then
    begin
      vOK := aScan.ReadText(vText) and vText.TryToDouble(aCandle.High);
      Inc(vFields);
    end
    else if vKey.Match('low') then
    begin
      vOK := aScan.ReadText(vText) and vText.TryToDouble(aCandle.Low);
      Inc(vFields);
    end
    else if vKey.Match('close') then
    begin
      vOK := aScan.ReadText(vText) and vText.TryToDouble(aCandle.Close);
      Inc(vFields);
    end
    else if vKey.Match('volume') then
    begin
      vOK := aScan.ReadText(vText) and vText.TryToDouble(aCandle.Volume);
      Inc(vFields);
    end
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := vFields = 6;
end;

{ the common walk of market_trades, ticker and candles frames }
function DoScanItems(const aText: string; aKind: TDoItemKind;
  const aMarket: TsgcTraderCoinbaseMarket; var aTrades: TArray<TsgcTraderTrade>;
  var aTicker: TsgcTraderTicker; var aCandles: TArray<TsgcTraderCandle>;
  out aCount: Integer; out aTime: Int64): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey: TsgcTraderJSONScanRange;
  vFirst, vElement, vMember, vItem, vOK, vMatch: Boolean;
  vSeq: Int64;
  vTrade: TsgcTraderTrade;
  vCandle: TsgcTraderCandle;
begin
  Result := False;
  aCount := 0;
  aTime := 0;
  vSeq := 0;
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
    if not vKey.Match('events') then
    begin
      if not DoRootMember(vScan, vKey, aTime, vSeq) then
        Exit;
      Continue;
    end;
    if not vScan.BeginArray then
      Exit;
    vElement := True;
    repeat
      case vScan.NextElement(vElement) of
        jssError:
          Exit;
        jssEnd:
          Break;
      end;
      if not vScan.BeginObject then
        Exit;
      vMember := True;
      repeat
        case vScan.NextMember(vMember, vKey) of
          jssError:
            Exit;
          jssEnd:
            Break;
        end;
        if ((aKind = dikTrade) and vKey.Match('trades')) or
          ((aKind = dikTicker) and vKey.Match('tickers')) or
          ((aKind = dikCandle) and vKey.Match('candles')) then
        begin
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
            case aKind of
              dikTrade:
                begin
                  vOK := DoScanTrade(vScan, aMarket, vTrade, vMatch);
                  if vOK and vMatch then
                  begin
                    if aCount >= Length(aTrades) then
                      SetLength(aTrades, aCount * 2 + 8);
                    aTrades[aCount] := vTrade;
                    Inc(aCount);
                  end;
                end;
              dikTicker:
                begin
                  vOK := DoScanTicker(vScan, aMarket, aTicker, vMatch);
                  if vOK and vMatch then
                    Inc(aCount);
                end;
            else
              begin
                vOK := DoScanCandle(vScan, aMarket, vCandle, vMatch);
                if vOK and vMatch then
                begin
                  if aCount >= Length(aCandles) then
                    SetLength(aCandles, aCount * 2 + 8);
                  aCandles[aCount] := vCandle;
                  Inc(aCount);
                end;
              end;
            end;
            if not vOK then
              Exit;
          until False;
        end
        else if not vScan.SkipValue then
          Exit;
      until False;
    until False;
  until False;
  Result := vScan.Finish;
end;

function sgcTraderCoinbaseParseTrades(const aText: string;
  const aMarket: TsgcTraderCoinbaseMarket; var aTrades: TArray<TsgcTraderTrade>;
  out aCount: Integer): Boolean;
var
  vTicker: TsgcTraderTicker;
  vCandles: TArray<TsgcTraderCandle>;
  vTime: Int64;
  vTrade: TsgcTraderTrade;
  i: Integer;
begin
  vTicker := Default (TsgcTraderTicker);
  vCandles := nil;
  Result := DoScanItems(aText, dikTrade, aMarket, aTrades, vTicker, vCandles,
    aCount, vTime);
  // trade ids grow with time: the snapshot is newest first
  if Result and (aCount > 1) and
    (StrToInt64Def(aTrades[0].TradeId, 0) > StrToInt64Def(aTrades[aCount - 1]
    .TradeId, 0)) then
    for i := 0 to aCount div 2 - 1 do
    begin
      vTrade := aTrades[i];
      aTrades[i] := aTrades[aCount - 1 - i];
      aTrades[aCount - 1 - i] := vTrade;
    end;
end;

function sgcTraderCoinbaseParseTicker(const aText: string;
  const aMarket: TsgcTraderCoinbaseMarket;
  var aTicker: TsgcTraderTicker): Boolean;
var
  vTrades: TArray<TsgcTraderTrade>;
  vCandles: TArray<TsgcTraderCandle>;
  vCount: Integer;
  vTime: Int64;
begin
  vTrades := nil;
  vCandles := nil;
  Result := DoScanItems(aText, dikTicker, aMarket, vTrades, aTicker, vCandles,
    vCount, vTime) and (vCount > 0);
  if Result then
  begin
    aTicker.Symbol := aMarket.Symbol;
    if vTime > 0 then
      aTicker.Time := vTime;
  end;
end;

function sgcTraderCoinbaseParseCandles(const aText: string;
  const aMarket: TsgcTraderCoinbaseMarket;
  var aCandles: TArray<TsgcTraderCandle>; out aCount: Integer): Boolean;
var
  vTrades: TArray<TsgcTraderTrade>;
  vTicker: TsgcTraderTicker;
  vTime: Int64;
  i: Integer;
begin
  vTrades := nil;
  vTicker := Default (TsgcTraderTicker);
  Result := DoScanItems(aText, dikCandle, aMarket, vTrades, vTicker, aCandles,
    aCount, vTime);
  if Result then
  begin
    DoSortCandles(aCandles, aCount);
    // ... the channel has no closed flag: a bucket is final once the frame
    // ... time is past its end
    for i := 0 to aCount - 1 do
      aCandles[i].Closed := (vTime > 0) and
        (aCandles[i].OpenTime + sgcTraderIntervalMs(ti5m) <= vTime);
  end;
end;

{ private half }

function DoObj(aObject: TJSONObject; const aName: string): TJSONObject;
var
  vValue: TJSONValue;
begin
  Result := nil;
  if aObject = nil then
    Exit;
  vValue := aObject.GetValue(aName);
  if vValue is TJSONObject then
    Result := TJSONObject(vValue);
end;

function DoArr(aObject: TJSONObject; const aName: string): TJSONArray;
var
  vValue: TJSONValue;
begin
  Result := nil;
  if aObject = nil then
    Exit;
  vValue := aObject.GetValue(aName);
  if vValue is TJSONArray then
    Result := TJSONArray(vValue);
end;

{ the root object of a body, nil when it is not one; the caller frees it }
function DoRoot(const aBody: string): TJSONObject;
var
  vRoot: TJSONValue;
begin
  Result := nil;
  vRoot := TJSONValue.ParseJSONValue(aBody, True);
  if vRoot is TJSONObject then
    Result := TJSONObject(vRoot)
  else
    vRoot.Free;
end;

{ exact decimal of an optional field: '' or absent is zero }
function DoDec(aObject: TJSONObject; const aName: string): TsgcTraderDecimal;
begin
  if not DoDecTry(aObject, aName, Result) then
    raise EsgcTraderCoinbase.CreateFmt('"%s": invalid decimal "%s"',
      [aName, DoStrOpt(aObject, aName, '')]);
end;

{ post_only is a JSON bool in REST and may be a string in the user channel }
function DoPostOnly(aObject: TJSONObject): Boolean;
begin
  Result := DoBoolOpt(aObject, 'post_only') or
    SameText(DoStrOpt(aObject, 'post_only', ''), 'true');
end;

function DoPage(aRoot: TJSONObject): TsgcTraderCoinbasePage;
begin
  Result.Cursor := DoStrOpt(aRoot, 'cursor', '');
  Result.HasNext := DoBoolOpt(aRoot, 'has_next');
end;

function DoSymbolOf(const aProductId: string): string;
var
  vSymbol: TsgcTraderSymbol;
begin
  if sgcTraderCoinbaseProductToSymbol(aProductId, vSymbol) then
    Result := vSymbol.Base + '/' + vSymbol.Quote
  else
    Result := '';
end;

function DoSideOf(const aSide: string): TsgcTraderSide;
begin
  if SameText(aSide, 'SELL') then
    Result := tsSell
  else if SameText(aSide, 'BUY') then
    Result := tsBuy
  else
    raise EsgcTraderCoinbase.CreateFmt('invalid side "%s"', [aSide]);
end;

function DoTimeInForce(const aText: string; aPostOnly: Boolean)
  : TsgcTraderTimeInForce;
begin
  if aText = 'IMMEDIATE_OR_CANCEL' then
    Result := ttfIOC
  else if aText = 'FILL_OR_KILL' then
    Result := ttfFOK
  else if aPostOnly then
    Result := ttfPostOnly
  else
    Result := ttfGTC;
end;

function sgcTraderCoinbaseOrderStatus(const aStatus: string; aFilled: Boolean)
  : TsgcTraderOrderStatus;
begin
  if (aStatus = 'OPEN') or (aStatus = 'PENDING') or (aStatus = 'QUEUED') or
    (aStatus = 'EDIT_QUEUED') then
  begin
    if aFilled then
      Result := tosPartiallyFilled
    else
      Result := tosNew;
  end
  else if aStatus = 'FILLED' then
    Result := tosFilled
  else if aStatus = 'CANCELLED' then
    Result := tosCanceled
  else if aStatus = 'CANCEL_QUEUED' then
    Result := tosPendingCancel
  else if aStatus = 'EXPIRED' then
    Result := tosExpired
  else if aStatus = 'FAILED' then
    Result := tosRejected
  else
    Result := tosUnknown;
end;

function sgcTraderCoinbaseParseCreateAck(const aBody: string;
  out aOrderId: string; out aError: TsgcTraderCoinbaseError): Boolean;
var
  vRoot, vNode: TJSONObject;
begin
  aOrderId := '';
  aError := Default (TsgcTraderCoinbaseError);
  vRoot := DoRoot(aBody);
  if vRoot = nil then
    raise EsgcTraderCoinbase.Create('malformed create order answer');
  try
    Result := DoBoolOpt(vRoot, 'success');
    if Result then
    begin
      vNode := DoObj(vRoot, 'success_response');
      if vNode <> nil then
        aOrderId := DoStrOpt(vNode, 'order_id', '');
      if aOrderId = '' then
        aOrderId := DoStrOpt(vRoot, 'order_id', '');
      if aOrderId = '' then
        raise EsgcTraderCoinbase.Create('create order answer without order_id');
      Exit;
    end;
    vNode := DoObj(vRoot, 'error_response');
    if vNode = nil then
      vNode := vRoot;
    aError.Error := DoStrOpt(vNode, 'new_order_failure_reason', '');
    if aError.Error = '' then
      aError.Error := DoStrOpt(vNode, 'error', '');
    if aError.Error = '' then
      aError.Error := DoStrOpt(vRoot, 'failure_reason',
        'UNKNOWN_FAILURE_REASON');
    aError.Message := DoStrOpt(vNode, 'message', '');
    if DoStrOpt(vNode, 'error_details', '') <> '' then
      aError.Message := Trim(aError.Message + ' ' + DoStrOpt(vNode,
        'error_details', ''));
  finally
    vRoot.Free;
  end;
end;

function sgcTraderCoinbaseParseEditAck(const aBody: string;
  out aReason: string): Boolean;
var
  vRoot: TJSONObject;
  vErrors: TJSONArray;
  vItem: TJSONObject;
begin
  aReason := '';
  vRoot := DoRoot(aBody);
  if vRoot = nil then
    raise EsgcTraderCoinbase.Create('malformed edit order answer');
  try
    Result := DoBoolOpt(vRoot, 'success');
    if Result then
      Exit;
    vErrors := DoArr(vRoot, 'errors');
    if (vErrors <> nil) and (vErrors.Count > 0) and
      (vErrors.Items[0] is TJSONObject) then
    begin
      vItem := TJSONObject(vErrors.Items[0]);
      aReason := DoStrOpt(vItem, 'edit_failure_reason', '');
      if (aReason = '') or (aReason = 'UNKNOWN_EDIT_ORDER_FAILURE_REASON') then
        aReason := DoStrOpt(vItem, 'preview_failure_reason', aReason);
    end;
    if aReason = '' then
      aReason := 'UNKNOWN_EDIT_ORDER_FAILURE_REASON';
  finally
    vRoot.Free;
  end;
end;

function sgcTraderCoinbaseParseCancel(const aBody: string;
  out aItems: TArray<TsgcTraderCoinbaseCancelItem>): Boolean;
var
  vRoot, vItem: TJSONObject;
  vResults: TJSONArray;
  i: Integer;
begin
  Result := False;
  aItems := nil;
  vRoot := DoRoot(aBody);
  if vRoot = nil then
    Exit;
  try
    vResults := DoArr(vRoot, 'results');
    if vResults = nil then
      Exit;
    SetLength(aItems, vResults.Count);
    for i := 0 to vResults.Count - 1 do
    begin
      if not(vResults.Items[i] is TJSONObject) then
        Exit;
      vItem := TJSONObject(vResults.Items[i]);
      aItems[i].OrderId := DoStrOpt(vItem, 'order_id', '');
      aItems[i].Success := DoBoolOpt(vItem, 'success');
      aItems[i].FailureReason := DoStrOpt(vItem, 'failure_reason', '');
    end;
    Result := True;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderCoinbaseCancelIsFinal(const aReason: string): Boolean;
begin
  Result := (aReason = 'UNKNOWN_CANCEL_ORDER') or
    (aReason = 'ORDER_IS_FULLY_FILLED') or
    (aReason = 'DUPLICATE_CANCEL_REQUEST');
end;

{ order_configuration of a REST order: type, time in force, size and prices }
procedure DoConfiguration(aConfig: TJSONObject;
  var aUpdate: TsgcTraderCoinbaseOrderUpdate);
var
  vName: string;
  vNode: TJSONObject;
begin
  aUpdate.Known := False;
  if (aConfig = nil) or (aConfig.Count = 0) or
    not(aConfig.Pairs[0].JsonValue is TJSONObject) then
    Exit;
  vName := aConfig.Pairs[0].JsonString.Value;
  vNode := TJSONObject(aConfig.Pairs[0].JsonValue);
  aUpdate.Order.Qty := DoDec(vNode, 'base_size');
  aUpdate.Order.Price := DoDec(vNode, 'limit_price');
  aUpdate.Order.StopPrice := DoDec(vNode, 'stop_price');
  aUpdate.Known := True;
  if (vName = 'market_market_ioc') or (vName = 'market_market_fok') then
  begin
    aUpdate.Order.OrderType := totMarket;
    aUpdate.Order.TimeInForce := ttfIOC;
  end
  else if (vName = 'limit_limit_gtc') or (vName = 'limit_limit_gtd') then
  begin
    aUpdate.Order.OrderType := totLimit;
    if DoPostOnly(vNode) then
      aUpdate.Order.TimeInForce := ttfPostOnly
    else
      aUpdate.Order.TimeInForce := ttfGTC;
  end
  else if vName = 'limit_limit_fok' then
  begin
    aUpdate.Order.OrderType := totLimit;
    aUpdate.Order.TimeInForce := ttfFOK;
  end
  else if vName = 'sor_limit_ioc' then
  begin
    aUpdate.Order.OrderType := totLimit;
    aUpdate.Order.TimeInForce := ttfIOC;
  end
  else if (vName = 'stop_limit_stop_limit_gtc') or
    (vName = 'stop_limit_stop_limit_gtd') then
  begin
    aUpdate.Order.OrderType := totStopLimit;
    aUpdate.Order.TimeInForce := ttfGTC;
  end
  else
    aUpdate.Known := False;
  // ... a market order by quote size has no base quantity
  if aUpdate.Order.Qty.IsZero and (aUpdate.Order.OrderType <> totMarket) then
    aUpdate.Known := False;
end;

function DoRestOrder(aItem: TJSONObject): TsgcTraderCoinbaseOrderUpdate;
begin
  Result := Default (TsgcTraderCoinbaseOrderUpdate);
  Result.ProductId := DoStrOpt(aItem, 'product_id', '');
  Result.Order.ExchangeOrderId := DoStrOpt(aItem, 'order_id', '');
  Result.Order.ClientOrderId := DoStrOpt(aItem, 'client_order_id', '');
  Result.Order.Symbol := DoSymbolOf(Result.ProductId);
  Result.Order.Side := DoSideOf(DoStrOpt(aItem, 'side', ''));
  DoConfiguration(DoObj(aItem, 'order_configuration'), Result);
  Result.Order.FilledQty := DoDec(aItem, 'filled_size');
  Result.Order.AvgFillPrice := DoDec(aItem, 'average_filled_price');
  Result.TotalFees := DoDec(aItem, 'total_fees');
  Result.Order.Status := sgcTraderCoinbaseOrderStatus
    (DoStrOpt(aItem, 'status', ''), Result.Order.FilledQty.Sign > 0);
  Result.Order.CreateTime := sgcTraderCoinbaseIsoToMs
    (DoStrOpt(aItem, 'created_time', ''));
  Result.Order.UpdateTime := sgcTraderCoinbaseIsoToMs
    (DoStrOpt(aItem, 'last_fill_time', ''));
  if Result.Order.UpdateTime <= 0 then
    Result.Order.UpdateTime := Result.Order.CreateTime;
  Result.Order.RejectReason := DoStrOpt(aItem, 'reject_reason', '');
  if Result.Order.Symbol = '' then
    Result.Known := False;
end;

function sgcTraderCoinbaseParseRestOrders(const aBody: string;
  out aOrders: TArray<TsgcTraderCoinbaseOrderUpdate>;
  out aPage: TsgcTraderCoinbasePage): Boolean;
var
  vRoot, vOne: TJSONObject;
  vList: TJSONArray;
  i: Integer;
begin
  Result := False;
  aOrders := nil;
  aPage := Default (TsgcTraderCoinbasePage);
  vRoot := DoRoot(aBody);
  if vRoot = nil then
    Exit;
  try
    vOne := DoObj(vRoot, 'order');
    if vOne <> nil then
    begin
      SetLength(aOrders, 1);
      aOrders[0] := DoRestOrder(vOne);
      Exit(True);
    end;
    vList := DoArr(vRoot, 'orders');
    if vList = nil then
      Exit;
    aPage := DoPage(vRoot);
    SetLength(aOrders, vList.Count);
    for i := 0 to vList.Count - 1 do
    begin
      if not(vList.Items[i] is TJSONObject) then
        Exit;
      aOrders[i] := DoRestOrder(TJSONObject(vList.Items[i]));
    end;
    Result := True;
  finally
    vRoot.Free;
  end;
end;

function DoUserOrder(aItem: TJSONObject): TsgcTraderCoinbaseOrderUpdate;
var
  vType: string;
  vLeaves: TsgcTraderDecimal;
begin
  Result := Default (TsgcTraderCoinbaseOrderUpdate);
  Result.Known := True;
  Result.ProductId := DoStrOpt(aItem, 'product_id', '');
  Result.Order.ExchangeOrderId := DoStrOpt(aItem, 'order_id', '');
  Result.Order.ClientOrderId := DoStrOpt(aItem, 'client_order_id', '');
  Result.Order.Symbol := DoSymbolOf(Result.ProductId);
  Result.Order.Side := DoSideOf(DoStrOpt(aItem, 'order_side', ''));
  vType := DoStrOpt(aItem, 'order_type', '');
  if vType = 'LIMIT' then
    Result.Order.OrderType := totLimit
  else if vType = 'MARKET' then
    Result.Order.OrderType := totMarket
  else if vType = 'STOP_LIMIT' then
    Result.Order.OrderType := totStopLimit
  else
    Result.Known := False;
  Result.Order.TimeInForce := DoTimeInForce(DoStrOpt(aItem, 'time_in_force',
    ''), DoPostOnly(aItem));
  if Result.Order.OrderType = totStopLimit then
    Result.Order.TimeInForce := ttfGTC;
  Result.Order.Price := DoDec(aItem, 'limit_price');
  Result.Order.StopPrice := DoDec(aItem, 'stop_price');
  Result.Order.FilledQty := DoDec(aItem, 'cumulative_quantity');
  vLeaves := DoDec(aItem, 'leaves_quantity');
  Result.Order.Qty := Result.Order.FilledQty + vLeaves;
  Result.Order.AvgFillPrice := DoDec(aItem, 'avg_price');
  Result.TotalFees := DoDec(aItem, 'total_fees');
  Result.Order.Status := sgcTraderCoinbaseOrderStatus
    (DoStrOpt(aItem, 'status', ''), Result.Order.FilledQty.Sign > 0);
  Result.Order.CreateTime := sgcTraderCoinbaseIsoToMs
    (DoStrOpt(aItem, 'creation_time', ''));
  Result.Order.UpdateTime := Result.Order.CreateTime;
  Result.Order.RejectReason := DoStrOpt(aItem, 'reject_reason', '');
  if Result.Order.RejectReason = '' then
    Result.Order.RejectReason := DoStrOpt(aItem, 'cancel_reason', '');
  if Result.Order.Symbol = '' then
    Result.Known := False;
end;

function sgcTraderCoinbaseParseUser(const aText: string;
  out aOrders: TArray<TsgcTraderCoinbaseOrderUpdate>;
  out aSnapshot: Boolean): Boolean;
var
  vRoot, vEvent: TJSONObject;
  vEvents, vList: TJSONArray;
  vTime: Int64;
  i, j, n: Integer;
begin
  Result := False;
  aOrders := nil;
  aSnapshot := False;
  vRoot := DoRoot(aText);
  if vRoot = nil then
    Exit;
  try
    vEvents := DoArr(vRoot, 'events');
    if vEvents = nil then
      Exit;
    vTime := sgcTraderCoinbaseIsoToMs(DoStrOpt(vRoot, 'timestamp', ''));
    n := 0;
    for i := 0 to vEvents.Count - 1 do
    begin
      if not(vEvents.Items[i] is TJSONObject) then
        Exit;
      vEvent := TJSONObject(vEvents.Items[i]);
      if DoStrOpt(vEvent, 'type', '') = 'snapshot' then
        aSnapshot := True;
      vList := DoArr(vEvent, 'orders');
      if vList = nil then
        Continue;
      SetLength(aOrders, n + vList.Count);
      for j := 0 to vList.Count - 1 do
      begin
        if not(vList.Items[j] is TJSONObject) then
          Exit;
        aOrders[n] := DoUserOrder(TJSONObject(vList.Items[j]));
        if vTime > 0 then
          aOrders[n].Order.UpdateTime := vTime;
        Inc(n);
      end;
    end;
    Result := True;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderCoinbaseParseFills(const aBody: string;
  out aFills: TArray<TsgcTraderFill>;
  out aPage: TsgcTraderCoinbasePage): Boolean;
var
  vRoot, vItem: TJSONObject;
  vList: TJSONArray;
  vSymbol: TsgcTraderSymbol;
  vProduct: string;
  i: Integer;
begin
  Result := False;
  aFills := nil;
  aPage := Default (TsgcTraderCoinbasePage);
  vRoot := DoRoot(aBody);
  if vRoot = nil then
    Exit;
  try
    vList := DoArr(vRoot, 'fills');
    if vList = nil then
      Exit;
    aPage.Cursor := DoStrOpt(vRoot, 'cursor', '');
    aPage.HasNext := aPage.Cursor <> '';
    SetLength(aFills, vList.Count);
    for i := 0 to vList.Count - 1 do
    begin
      if not(vList.Items[i] is TJSONObject) then
        Exit;
      vItem := TJSONObject(vList.Items[i]);
      vProduct := DoStrOpt(vItem, 'product_id', '');
      if not sgcTraderCoinbaseProductToSymbol(vProduct, vSymbol) then
        raise EsgcTraderCoinbase.CreateFmt('fill of an unknown product "%s"',
          [vProduct]);
      aFills[i] := Default (TsgcTraderFill);
      aFills[i].TradeId := DoStrOpt(vItem, 'trade_id', '');
      if aFills[i].TradeId = '' then
        aFills[i].TradeId := DoStrOpt(vItem, 'entry_id', '');
      aFills[i].ExchangeOrderId := DoStrOpt(vItem, 'order_id', '');
      aFills[i].Symbol := vSymbol.Base + '/' + vSymbol.Quote;
      aFills[i].Side := DoSideOf(DoStrOpt(vItem, 'side', 'BUY'));
      aFills[i].Price := DoDec(vItem, 'price');
      aFills[i].Qty := DoDec(vItem, 'size');
      aFills[i].Fee := DoDec(vItem, 'commission');
      // ... assumption: the fills answer names no commission currency, spot
      // ... commissions are charged in the quote asset of the product
      aFills[i].FeeAsset := vSymbol.Quote;
      aFills[i].IsMaker := DoStrOpt(vItem, 'liquidity_indicator', '') = 'MAKER';
      aFills[i].Time := sgcTraderCoinbaseIsoToMs
        (DoStrOpt(vItem, 'trade_time', ''));
    end;
    Result := True;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderCoinbaseParseAccounts(const aBody: string;
  out aBalances: TArray<TsgcTraderBalance>;
  out aPage: TsgcTraderCoinbasePage): Boolean;
var
  vRoot, vItem: TJSONObject;
  vList: TJSONArray;
  i, n: Integer;
begin
  Result := False;
  aBalances := nil;
  aPage := Default (TsgcTraderCoinbasePage);
  vRoot := DoRoot(aBody);
  if vRoot = nil then
    Exit;
  try
    vList := DoArr(vRoot, 'accounts');
    if vList = nil then
      Exit;
    aPage := DoPage(vRoot);
    SetLength(aBalances, vList.Count);
    n := 0;
    for i := 0 to vList.Count - 1 do
    begin
      if not(vList.Items[i] is TJSONObject) then
        Exit;
      vItem := TJSONObject(vList.Items[i]);
      aBalances[n].Asset := UpperCase(DoStrOpt(vItem, 'currency', ''));
      if aBalances[n].Asset = '' then
        Continue;
      aBalances[n].Free := DoDec(DoObj(vItem, 'available_balance'), 'value');
      aBalances[n].Locked := DoDec(DoObj(vItem, 'hold'), 'value');
      Inc(n);
    end;
    SetLength(aBalances, n);
    Result := True;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderCoinbaseParseFeeTier(const aBody: string;
  out aMaker, aTaker: TsgcTraderDecimal): Boolean;
var
  vRoot, vTier: TJSONObject;
begin
  Result := False;
  aMaker := TsgcTraderDecimal.Zero;
  aTaker := TsgcTraderDecimal.Zero;
  vRoot := DoRoot(aBody);
  if vRoot = nil then
    Exit;
  try
    vTier := DoObj(vRoot, 'fee_tier');
    if vTier = nil then
      Exit;
    Result := DoDecTry(vTier, 'maker_fee_rate', aMaker) and
      DoDecTry(vTier, 'taker_fee_rate', aTaker) and
      (DoStrOpt(vTier, 'maker_fee_rate', '') <> '') and
      (DoStrOpt(vTier, 'taker_fee_rate', '') <> '');
  finally
    vRoot.Free;
  end;
end;

function sgcTraderCoinbaseSubscribed(const aText, aChannel: string): Boolean;
var
  vRoot, vEvent, vSubs: TJSONObject;
  vEvents: TJSONArray;
  i: Integer;
begin
  Result := False;
  vRoot := DoRoot(aText);
  if vRoot = nil then
    Exit;
  try
    vEvents := DoArr(vRoot, 'events');
    if vEvents = nil then
      Exit;
    for i := 0 to vEvents.Count - 1 do
      if vEvents.Items[i] is TJSONObject then
      begin
        vEvent := TJSONObject(vEvents.Items[i]);
        vSubs := DoObj(vEvent, 'subscriptions');
        if (vSubs <> nil) and (vSubs.GetValue(aChannel) <> nil) then
          Exit(True);
      end;
  finally
    vRoot.Free;
  end;
end;

end.
