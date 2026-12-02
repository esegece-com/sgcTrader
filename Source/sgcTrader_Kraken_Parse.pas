{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Kraken_Parse;

{$I sgcVer.inc}
{ Kraken Spot parse and normalize functions, public half (WS v2 market data
  and the public REST endpoints). No network, no VCL.

  Sources, fetched 2026-11-26:
  - WS v2: https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/book
  and the ticker, trade, ohlc, instrument, status and heartbeat pages beside
  it; checksum guide:
  https://docs.kraken.com/exchange/guides/websockets/book-checksum-v2
  - REST: https://docs.kraken.com/api-reference/market-data/get-tradable-asset-pairs,
  get-ohlc-data and get-server-time.

  Symbols. The unified symbol is the WS v2 symbol (BTC/USD; v2 never sends
  XBT). REST names a pair by its altname (XBTUSD). The AssetPairs wsname is
  the v1 form (XBT/USD) and becomes the v2 symbol with the asset map XBT to
  BTC and XDG to DOGE. Pairs without a wsname, dark pool pairs (altname
  ending in .d), assets that are not currencies (tokenized stocks) and names
  that are not plain letters and digits are skipped and counted.

  Numbers. WS v2 sends prices and quantities as JSON numbers in their
  shortest form, sometimes with an exponent (1e-08). They are read exactly,
  never through a float.

  Checksum. CRC32 (IEEE, unsigned) of the top 10 asks (best first) and then
  the top 10 bids (best first): each price formatted with the price_precision
  of the pair and each quantity with its qty_precision, the "." removed and
  the leading zeros stripped. In ticks that is the decimal text of
  PriceTicks * PriceScale and QtyLots * QtyScale, with PriceScale =
  price_increment * 10^price_precision (the bspKrakenV2 rule of
  sgcTrader_OrderBook). AssetPairs pair_decimals and lot_decimals are the
  two precisions. }

interface

uses
  System.SysUtils, System.Classes,
  // sgc
  sgcTrader_Decimal, sgcTrader_Types, sgcTrader_JSONScan, sgcTrader_OrderBook,
  sgcTrader_Candles;

const
  CS_SGCTRADER_KRAKEN_CHECKSUM_DEPTH = 10;
  { REST OHLC answers the most recent 720 bars and cannot page back }
  CS_SGCTRADER_KRAKEN_OHLC_MAX = 720;

type
  { a REST answer with a non empty "error" array }
  EsgcTraderKrakenVenue = class(Exception);

  { what the adapter keeps per pair: names, precisions and the grids }
  TsgcTraderKrakenMarket = record
    Symbol: string;
    AltName: string;
    PricePrecision: Integer;
    QtyPrecision: Integer;
    PriceStep: TsgcTraderDecimal;
    QtyStep: TsgcTraderDecimal;
    PriceGrid: TsgcTraderJSONScanGrid;
    QtyGrid: TsgcTraderJSONScanGrid;
    { checksum digits = ticks * scale; 0 when the step is finer than the
      precision (no checksum is verified then) }
    PriceScale: Int64;
    QtyScale: Int64;
    function Init(const aSymbol, aAltName: string;
      const aPriceStep, aQtyStep: TsgcTraderDecimal;
      aPricePrecision, aQtyPrecision: Integer): Boolean;
  end;

  TsgcTraderKrakenPair = record
    Instrument: TsgcTraderInstrument;
    AltName: string;
    PricePrecision: Integer;
    QtyPrecision: Integer;
  end;

  TsgcTraderKrakenPairs = record
    Pairs: TArray<TsgcTraderKrakenPair>;
    Skipped: Integer;
  end;

  TsgcTraderKrakenChannel = (kchNone, kchBook, kchTrade, kchTicker, kchOHLC,
    kchHeartbeat, kchStatus, kchInstrument, kchOther);

  { top level of one WS v2 message: Method is set for the answers (acks,
    pong), Channel for the pushes; Symbol is the symbol of the first data
    item or of the ack result }
  TsgcTraderKrakenRoute = record
    Channel: TsgcTraderKrakenChannel;
    IsSnapshot: Boolean;
    Method: string;
    Success: Boolean;
    Error: string;
    Symbol: string;
  end;

  { one book message; the arrays grow and are reused }
  TsgcTraderKrakenBookUpdate = record
    Bids: TArray<TsgcTraderBookLevel>;
    Asks: TArray<TsgcTraderBookLevel>;
    BidCount: Integer;
    AskCount: Integer;
    Checksum: Cardinal;
    HasChecksum: Boolean;
    Time: Int64;
    IsSnapshot: Boolean;
    procedure Init(aCapacity: Integer);
    { the sequence info of the bspKrakenV2 rule, aDepth: subscribed depth }
    function SeqInfo(const aMarket: TsgcTraderKrakenMarket; aDepth: Integer)
      : TsgcTraderBookSeqInfo;
  end;

  TsgcTraderKrakenTextLevel = record
    Price: string;
    Qty: string;
  end;

  { XBT to BTC, XDG to DOGE, other assets unchanged }
function sgcTraderKrakenAssetName(const aAsset: string): string;
{ AssetPairs wsname (v1, XBT/USD) to the v2 symbol (BTC/USD); '' when it is
  not BASE/QUOTE }
function sgcTraderKrakenWsSymbol(const aWsName: string): string;
{ a JSON number (exponent allowed) as its exact decimal text }
function sgcTraderKrakenNumberText(const aText: string;
  out aValue: string): Boolean;
{ RFC 3339 UTC ("2023-10-06T17:35:55.440295Z") to ms UTC epoch }
function sgcTraderKrakenParseTime(const aText: string; out aMs: Int64): Boolean;
{ minutes of a candle interval, 0 when Kraken has none }
function sgcTraderKrakenIntervalMinutes(aInterval: TsgcTraderInterval): Integer;
function sgcTraderKrakenTryMinutesToInterval(aMinutes: Integer;
  out aInterval: TsgcTraderInterval): Boolean;
{ REST: the joined "error" array, '' when empty or absent }
function sgcTraderKrakenRestError(const aBody: string): string;
{ REST AssetPairs; raises EsgcTraderKrakenVenue on an error answer }
function sgcTraderKrakenParseAssetPairs(const aBody, aBrokerId: string)
  : TsgcTraderKrakenPairs;
{ WS v2 instrument snapshot or update (pairs) }
function sgcTraderKrakenParseWSInstruments(const aRaw, aBrokerId: string)
  : TsgcTraderKrakenPairs;
{ REST Time: unixtime in ms; raises EsgcTraderKrakenVenue }
function sgcTraderKrakenParseServerTime(const aBody: string): Int64;
{ REST OHLC rows, oldest first, the last one is the open bar (Closed False);
  aLast: the "last" field (unix s); raises EsgcTraderKrakenVenue }
function sgcTraderKrakenParseOHLC(const aBody: string; out aLast: Int64)
  : TArray<TsgcTraderCandle>;
function sgcTraderKrakenRoute(const aRaw: string;
  out aRoute: TsgcTraderKrakenRoute): Boolean;
{ book snapshot or update of aMarket (exactly one data item) }
function sgcTraderKrakenParseBook(const aRaw: string;
  const aMarket: TsgcTraderKrakenMarket;
  var aBook: TsgcTraderKrakenBookUpdate): Boolean;
function sgcTraderKrakenParseTrades(const aRaw: string;
  const aMarket: TsgcTraderKrakenMarket;
  out aTrades: TArray<TsgcTraderTrade>): Boolean;
{ the full ticker of every update (fields that are absent are kept) }
function sgcTraderKrakenParseTicker(const aRaw: string;
  const aMarket: TsgcTraderKrakenMarket; var aTicker: TsgcTraderTicker)
  : Boolean;
{ WS ohlc: the bars of aMarket and their interval (open bars) }
function sgcTraderKrakenParseCandles(const aRaw: string;
  const aMarket: TsgcTraderKrakenMarket; out aInterval: TsgcTraderInterval;
  out aCandles: TArray<TsgcTraderCandle>): Boolean;
{ checksum text of one value: aPrecision decimals, "." removed, leading
  zeros stripped }
function sgcTraderKrakenLevelText(const aValue: string;
  aPrecision: Integer): string;
{ checksum text of the top 10 asks (best first) then the top 10 bids }
function sgcTraderKrakenChecksumText(const aAsks,
  aBids: array of TsgcTraderKrakenTextLevel;
  aPricePrecision, aQtyPrecision: Integer): string;

{ --- private half ---
  https://docs.kraken.com/api-reference/websocket-v2/executions,
  .../websocket-v2/balances, .../websocket-v2/add_order, amend_order,
  cancel_order, cancel_all; REST get-websockets-token, get-open-orders,
  get-orders-info, get-trades-info, get-account-balance }

const
  { a WS token is accepted within 15 minutes of its creation; the adapter
    requests a new one after 12 minutes and on every private connection }
  CS_SGCTRADER_KRAKEN_TOKEN_REFRESH_MS = 720000;

type
  { one item of the executions channel, one order of REST OpenOrders or
    QueryOrders, or one trade of REST QueryTrades; '' for a field the
    message does not carry; numbers are the exact wire text. Status uses the
    WS words (pending_new, new, partially_filled, filled, canceled,
    expired): a REST status is translated }
  TsgcTraderKrakenExec = record
    ExecType: string;
    Status: string;
    OrderId: string;
    ClOrdId: string;
    Symbol: string;
    { REST: descr.pair, the AssetPairs altname }
    Pair: string;
    Side: string;
    OrderType: string;
    TimeInForce: string;
    LimitPrice: string;
    OrderQty: string;
    CumQty: string;
    AvgPrice: string;
    PostOnly: string;
    Reason: string;
    { WS exec_id, REST trade txid: the same id }
    ExecId: string;
    LastQty: string;
    LastPrice: string;
    Liquidity: string;
    FeeQty: string;
    FeeAsset: string;
    Time: Int64;
    { REST (trades=true): the trade txids of the order }
    TradeIds: TArray<string>;
  end;

  TsgcTraderKrakenExecs = record
    Items: TArray<TsgcTraderKrakenExec>;
    IsSnapshot: Boolean;
    Sequence: Int64;
  end;

  TsgcTraderKrakenPrivateKind = (kpkNone, kpkExecutions, kpkBalances, kpkAnswer,
    kpkOther);

  { answer of a WS v2 request: subscribe, add_order, amend_order,
    cancel_order, cancel_all }
  TsgcTraderKrakenAnswer = record
    Method: string;
    { subscribe: result.channel }
    Channel: string;
    ReqId: Int64;
    Success: Boolean;
    Error: string;
    OrderId: string;
    ClOrdId: string;
    AmendId: string;
    Count: Integer;
  end;

function sgcTraderKrakenPrivateKind(const aRaw: string)
  : TsgcTraderKrakenPrivateKind;
function sgcTraderKrakenParseExecutions(const aRaw: string;
  out aExecs: TsgcTraderKrakenExecs): Boolean;
{ WS balances: a snapshot item counts its spot wallets, an update item its
  balance after the ledger entry (spot wallet only); Locked is 0 }
function sgcTraderKrakenParseBalances(const aRaw: string;
  out aBalances: TArray<TsgcTraderBalance>): Boolean;
function sgcTraderKrakenParseAnswer(const aRaw: string;
  out aAnswer: TsgcTraderKrakenAnswer): Boolean;
{ REST GetWebSocketsToken; raises EsgcTraderKrakenVenue }
function sgcTraderKrakenParseToken(const aBody: string;
  out aExpiresS: Integer): string;
{ REST OpenOrders (result.open) or QueryOrders (result); raises
  EsgcTraderKrakenVenue }
function sgcTraderKrakenParseRestOrders(const aBody: string)
  : TArray<TsgcTraderKrakenExec>;
{ REST QueryTrades (ExecType "trade"); raises EsgcTraderKrakenVenue }
function sgcTraderKrakenParseRestTrades(const aBody: string)
  : TArray<TsgcTraderKrakenExec>;
{ REST Balance; suffixed balances (ETH2.S, USD.M, staking and earn) are
  skipped; raises EsgcTraderKrakenVenue }
function sgcTraderKrakenParseRestBalance(const aBody: string)
  : TArray<TsgcTraderBalance>;
{ a REST asset code to the WS v2 name: XXBT BTC, ZUSD USD, XXDG DOGE }
function sgcTraderKrakenRestAsset(const aCode: string): string;
function sgcTraderKrakenOrderStatus(const aStatus: string;
  out aValue: TsgcTraderOrderStatus): Boolean;
{ applies the fields aExec carries to aOrder (ClientOrderId is kept); a
  trade item also gives its fill (Result True) }
function sgcTraderKrakenMergeExec(const aExec: TsgcTraderKrakenExec;
  var aOrder: TsgcTraderOrder; out aFill: TsgcTraderFill): Boolean;
{ subscribe frame of the executions (snap_orders, snap_trades) or the
  balances (snapshot) channel }
function sgcTraderKrakenPrivateSubscribe(const aChannel, aToken: string;
  aReqId: Integer): string;
function sgcTraderKrakenTokenDue(aMintedMs, aNowMs: Int64): Boolean;

implementation

uses
  System.JSON, System.StrUtils, System.Generics.Collections;

function DoPow10(aExp: Integer): Int64;
var
  i: Integer;
begin
  Result := 1;
  for i := 1 to aExp do
    Result := Result * 10;
end;

{ step * 10^precision as an integer, 0 when it is not one }
function DoScale(const aStep: TsgcTraderDecimal; aPrecision: Integer): Int64;
var
  vMantissa: Int64;
  vScale: Integer;
begin
  Result := 0;
  vMantissa := aStep.Mantissa;
  vScale := aStep.Scale;
  if (vMantissa <= 0) or (aPrecision < 0) or (aPrecision > 18) then
    Exit;
  while (vScale > aPrecision) and (vMantissa mod 10 = 0) do
  begin
    vMantissa := vMantissa div 10;
    Dec(vScale);
  end;
  if vScale > aPrecision then
    Exit;
  Result := vMantissa * DoPow10(aPrecision - vScale);
end;

{ TsgcTraderKrakenMarket }

function TsgcTraderKrakenMarket.Init(const aSymbol, aAltName: string;
  const aPriceStep, aQtyStep: TsgcTraderDecimal;
  aPricePrecision, aQtyPrecision: Integer): Boolean;
begin
  Symbol := aSymbol;
  AltName := aAltName;
  PricePrecision := aPricePrecision;
  QtyPrecision := aQtyPrecision;
  PriceStep := aPriceStep;
  QtyStep := aQtyStep;
  PriceScale := DoScale(aPriceStep, aPricePrecision);
  QtyScale := DoScale(aQtyStep, aQtyPrecision);
  Result := (aPriceStep.Sign > 0) and (aQtyStep.Sign > 0) and
    PriceGrid.Init(aPriceStep) and QtyGrid.Init(aQtyStep);
end;

{ TsgcTraderKrakenBookUpdate }

procedure TsgcTraderKrakenBookUpdate.Init(aCapacity: Integer);
begin
  SetLength(Bids, aCapacity);
  SetLength(Asks, aCapacity);
  BidCount := 0;
  AskCount := 0;
  Checksum := 0;
  HasChecksum := False;
  Time := 0;
  IsSnapshot := False;
end;

function TsgcTraderKrakenBookUpdate.SeqInfo(const aMarket
  : TsgcTraderKrakenMarket; aDepth: Integer): TsgcTraderBookSeqInfo;
begin
  Result := Default (TsgcTraderBookSeqInfo);
  Result.IsSnapshot := IsSnapshot;
  Result.EventTime := Time;
  Result.Checksum := Checksum;
  Result.HasChecksum := HasChecksum;
  Result.Depth := aDepth;
  Result.ChecksumDepth := CS_SGCTRADER_KRAKEN_CHECKSUM_DEPTH;
  Result.ChecksumPriceScale := aMarket.PriceScale;
  Result.ChecksumQtyScale := aMarket.QtyScale;
end;

{ names, numbers, time }

function sgcTraderKrakenAssetName(const aAsset: string): string;
begin
  if aAsset = 'XBT' then
    Result := 'BTC'
  else if aAsset = 'XDG' then
    Result := 'DOGE'
  else
    Result := aAsset;
end;

function sgcTraderKrakenWsSymbol(const aWsName: string): string;
var
  vPos: Integer;
begin
  Result := '';
  vPos := Pos('/', aWsName);
  if (vPos <= 1) or (vPos >= Length(aWsName)) then
    Exit;
  Result := sgcTraderKrakenAssetName(Copy(aWsName, 1, vPos - 1)) + '/' +
    sgcTraderKrakenAssetName(Copy(aWsName, vPos + 1, MaxInt));
end;

function sgcTraderKrakenNumberText(const aText: string;
  out aValue: string): Boolean;
var
  vValue: TsgcTraderDecimal;
begin
  aValue := '';
  Result := (aText <> '') and sgcTraderJSONScanToDecimal(PChar(aText),
    Length(aText), vValue);
  if Result then
    aValue := vValue.ToString;
end;

function DoDigits(const S: string; aPos, aCount: Integer;
  out aValue: Integer): Boolean;
var
  i: Integer;
begin
  Result := False;
  aValue := 0;
  if aPos + aCount - 1 > Length(S) then
    Exit;
  for i := aPos to aPos + aCount - 1 do
  begin
    if (S[i] < '0') or (S[i] > '9') then
      Exit;
    aValue := aValue * 10 + Ord(S[i]) - Ord('0');
  end;
  Result := True;
end;

function sgcTraderKrakenParseTime(const aText: string; out aMs: Int64): Boolean;
var
  vYear, vMonth, vDay, vHour, vMinute, vSecond, vMs, vDigits, i: Integer;
  vEra, vYoe, vDoy, vDoe, vMonthShift: Int64;
begin
  Result := False;
  aMs := 0;
  if (Length(aText) < 20) or (aText[5] <> '-') or (aText[8] <> '-') or
    (aText[11] <> 'T') or (aText[14] <> ':') or (aText[17] <> ':') then
    Exit;
  if not(DoDigits(aText, 1, 4, vYear) and DoDigits(aText, 6, 2, vMonth) and
    DoDigits(aText, 9, 2, vDay) and DoDigits(aText, 12, 2, vHour) and
    DoDigits(aText, 15, 2, vMinute) and DoDigits(aText, 18, 2, vSecond)) then
    Exit;
  vMs := 0;
  i := 20;
  if aText[i] = '.' then
  begin
    Inc(i);
    vDigits := 0;
    while (i <= Length(aText)) and (aText[i] >= '0') and (aText[i] <= '9') do
    begin
      if vDigits < 3 then
        vMs := vMs * 10 + Ord(aText[i]) - Ord('0');
      Inc(vDigits);
      Inc(i);
    end;
    if vDigits = 0 then
      Exit;
    while vDigits < 3 do
    begin
      vMs := vMs * 10;
      Inc(vDigits);
    end;
  end;
  if (i <> Length(aText)) or (aText[i] <> 'Z') then
    Exit;
  if (vMonth < 1) or (vMonth > 12) or (vDay < 1) or (vDay > 31) or (vHour > 23)
    or (vMinute > 59) or (vSecond > 60) or (vYear < 1970) then
    Exit;
  // days from the civil date (proleptic Gregorian)
  if vMonth <= 2 then
    Dec(vYear);
  vEra := vYear div 400;
  vYoe := vYear - vEra * 400;
  if vMonth > 2 then
    vMonthShift := vMonth - 3
  else
    vMonthShift := vMonth + 9;
  vDoy := (153 * vMonthShift + 2) div 5 + vDay - 1;
  vDoe := vYoe * 365 + vYoe div 4 - vYoe div 100 + vDoy;
  aMs := ((vEra * 146097 + vDoe - 719468) * 86400 + vHour * 3600 + vMinute * 60
    + vSecond) * 1000 + vMs;
  Result := True;
end;

function sgcTraderKrakenIntervalMinutes(aInterval: TsgcTraderInterval): Integer;
begin
  case aInterval of
    ti1m:
      Result := 1;
    ti5m:
      Result := 5;
    ti15m:
      Result := 15;
    ti30m:
      Result := 30;
    ti1h:
      Result := 60;
    ti4h:
      Result := 240;
    ti1d:
      Result := 1440;
    ti1w:
      Result := 10080;
  else
    Result := 0;
  end;
end;

function sgcTraderKrakenTryMinutesToInterval(aMinutes: Integer;
  out aInterval: TsgcTraderInterval): Boolean;
var
  vInterval: TsgcTraderInterval;
begin
  Result := False;
  aInterval := ti1m;
  if aMinutes <= 0 then
    Exit;
  for vInterval := Low(TsgcTraderInterval) to High(TsgcTraderInterval) do
    if sgcTraderKrakenIntervalMinutes(vInterval) = aMinutes then
    begin
      aInterval := vInterval;
      Exit(True);
    end;
end;

{ REST (System.JSON: not a hot path) }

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

function DoInt(aObject: TJSONObject; const aName: string;
  out aValue: Integer): Boolean;
begin
  Result := TryStrToInt(DoText(aObject, aName), aValue);
end;

function DoDecimal(const aText: string; out aValue: TsgcTraderDecimal): Boolean;
begin
  aValue := TsgcTraderDecimal.Zero;
  Result := (aText <> '') and sgcTraderJSONScanToDecimal(PChar(aText),
    Length(aText), aValue);
end;

function DoErrorOf(aRoot: TJSONValue): string;
var
  vErrors: TJSONValue;
  i: Integer;
begin
  Result := '';
  if not(aRoot is TJSONObject) then
    Exit;
  vErrors := TJSONObject(aRoot).GetValue('error');
  if not(vErrors is TJSONArray) then
    Exit;
  for i := 0 to TJSONArray(vErrors).Count - 1 do
  begin
    if Result <> '' then
      Result := Result + ', ';
    Result := Result + TJSONArray(vErrors).Items[i].Value;
  end;
end;

function DoParseRoot(const aBody, aWhat: string): TJSONValue;
var
  vError: string;
begin
  Result := TJSONObject.ParseJSONValue(aBody);
  if not(Result is TJSONObject) then
  begin
    Result.Free;
    raise EsgcTraderKrakenVenue.Create('Kraken ' + aWhat +
      ': malformed answer');
  end;
  vError := DoErrorOf(Result);
  if vError <> '' then
  begin
    Result.Free;
    raise EsgcTraderKrakenVenue.Create('Kraken ' + aWhat + ': ' + vError);
  end;
end;

function sgcTraderKrakenRestError(const aBody: string): string;
var
  vRoot: TJSONValue;
begin
  vRoot := TJSONObject.ParseJSONValue(aBody);
  try
    Result := DoErrorOf(vRoot);
  finally
    vRoot.Free;
  end;
end;

function DoStatusOf(const aStatus: string): TsgcTraderInstrumentStatus;
begin
  if (aStatus = 'online') or (aStatus = 'post_only') or (aStatus = 'limit_only')
    or (aStatus = 'reduce_only') then
    Result := tisTrading
  else if aStatus = 'delisted' then
    Result := tisDelisted
  else
    Result := tisHalted;
end;

function DoMakePair(const aSymbol, aAltName, aBrokerId, aStatus: string;
  const aTick, aLot, aMinQty, aMinNotional: TsgcTraderDecimal;
  aPricePrecision, aQtyPrecision: Integer;
  out aPair: TsgcTraderKrakenPair): Boolean;
var
  vSymbol: TsgcTraderSymbol;
begin
  Result := False;
  aPair := Default (TsgcTraderKrakenPair);
  if not TsgcTraderSymbol.TryParse(aSymbol, vSymbol) or
    (vSymbol.Kind <> tmkSpot) or (aTick.Sign <= 0) or (aLot.Sign <= 0) then
    Exit;
  aPair.AltName := aAltName;
  aPair.PricePrecision := aPricePrecision;
  aPair.QtyPrecision := aQtyPrecision;
  aPair.Instrument.BrokerId := aBrokerId;
  aPair.Instrument.Symbol := vSymbol;
  aPair.Instrument.NativeSymbol := aSymbol;
  aPair.Instrument.Kind := tmkSpot;
  aPair.Instrument.PriceTick := aTick;
  aPair.Instrument.LotStep := aLot;
  aPair.Instrument.MinQty := aMinQty;
  aPair.Instrument.MaxQty := TsgcTraderDecimal.Zero;
  aPair.Instrument.MinNotional := aMinNotional;
  aPair.Instrument.ContractSize := TsgcTraderDecimal.Create(1);
  aPair.Instrument.MaxLeverage := 1;
  aPair.Instrument.Status := DoStatusOf(aStatus);
  Result := True;
end;

function DoAssetPair(aObject: TJSONObject; const aBrokerId: string;
  out aPair: TsgcTraderKrakenPair): Boolean;
var
  vAltName, vWsName, vClass: string;
  vPricePrecision, vQtyPrecision: Integer;
  vTick, vMinQty, vMinNotional: TsgcTraderDecimal;
begin
  Result := False;
  aPair := Default (TsgcTraderKrakenPair);
  vAltName := DoText(aObject, 'altname');
  vWsName := DoText(aObject, 'wsname');
  if (vWsName = '') or (vAltName = '') or EndsText('.d', vAltName) then
    Exit;
  vClass := DoText(aObject, 'aclass_base');
  if (vClass <> '') and (vClass <> 'currency') then
    Exit;
  vClass := DoText(aObject, 'aclass_quote');
  if (vClass <> '') and (vClass <> 'currency') then
    Exit;
  if not DoInt(aObject, 'pair_decimals', vPricePrecision) or
    not DoInt(aObject, 'lot_decimals', vQtyPrecision) or (vPricePrecision < 0)
    or (vPricePrecision > 18) or (vQtyPrecision < 0) or (vQtyPrecision > 18)
  then
    Exit;
  if not DoDecimal(DoText(aObject, 'tick_size'), vTick) then
    vTick := TsgcTraderDecimal.Create(1, vPricePrecision);
  DoDecimal(DoText(aObject, 'ordermin'), vMinQty);
  DoDecimal(DoText(aObject, 'costmin'), vMinNotional);
  Result := DoMakePair(sgcTraderKrakenWsSymbol(vWsName), vAltName, aBrokerId,
    DoText(aObject, 'status'), vTick, TsgcTraderDecimal.Create(1,
    vQtyPrecision), vMinQty, vMinNotional, vPricePrecision,
    vQtyPrecision, aPair);
end;

function sgcTraderKrakenParseAssetPairs(const aBody, aBrokerId: string)
  : TsgcTraderKrakenPairs;
var
  vRoot, vResult: TJSONValue;
  vPair: TsgcTraderKrakenPair;
  i: Integer;
begin
  Result := Default (TsgcTraderKrakenPairs);
  vRoot := DoParseRoot(aBody, 'AssetPairs');
  try
    vResult := TJSONObject(vRoot).GetValue('result');
    if not(vResult is TJSONObject) then
      raise EsgcTraderKrakenVenue.Create('Kraken AssetPairs: no result');
    for i := 0 to TJSONObject(vResult).Count - 1 do
      if (TJSONObject(vResult).Pairs[i].JsonValue is TJSONObject) and
        DoAssetPair(TJSONObject(TJSONObject(vResult).Pairs[i].JsonValue),
        aBrokerId, vPair) then
        Result.Pairs := Result.Pairs + [vPair]
      else
        Inc(Result.Skipped);
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKrakenParseWSInstruments(const aRaw, aBrokerId: string)
  : TsgcTraderKrakenPairs;
var
  vRoot, vData, vPairs: TJSONValue;
  vItem: TJSONObject;
  vPair: TsgcTraderKrakenPair;
  vText: string;
  vTick, vLot, vMinQty, vMinNotional: TsgcTraderDecimal;
  vPricePrecision, vQtyPrecision, i: Integer;
begin
  Result := Default (TsgcTraderKrakenPairs);
  vRoot := TJSONObject.ParseJSONValue(aRaw);
  try
    if not(vRoot is TJSONObject) then
      Exit;
    vData := TJSONObject(vRoot).GetValue('data');
    if not(vData is TJSONObject) then
      Exit;
    vPairs := TJSONObject(vData).GetValue('pairs');
    if not(vPairs is TJSONArray) then
      Exit;
    for i := 0 to TJSONArray(vPairs).Count - 1 do
    begin
      if not(TJSONArray(vPairs).Items[i] is TJSONObject) then
      begin
        Inc(Result.Skipped);
        Continue;
      end;
      vItem := TJSONObject(TJSONArray(vPairs).Items[i]);
      vText := DoText(vItem, 'price_increment');
      if vText = '' then
        vText := DoText(vItem, 'tick_size');
      if DoDecimal(vText, vTick) and DoDecimal(DoText(vItem, 'qty_increment'),
        vLot) and DoInt(vItem, 'price_precision', vPricePrecision) and
        DoInt(vItem, 'qty_precision', vQtyPrecision) then
      begin
        DoDecimal(DoText(vItem, 'qty_min'), vMinQty);
        DoDecimal(DoText(vItem, 'cost_min'), vMinNotional);
        if DoMakePair(DoText(vItem, 'symbol'), '', aBrokerId,
          DoText(vItem, 'status'), vTick, vLot, vMinQty, vMinNotional,
          vPricePrecision, vQtyPrecision, vPair) then
        begin
          Result.Pairs := Result.Pairs + [vPair];
          Continue;
        end;
      end;
      Inc(Result.Skipped);
    end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKrakenParseServerTime(const aBody: string): Int64;
var
  vRoot, vResult: TJSONValue;
  vSeconds: Int64;
begin
  vRoot := DoParseRoot(aBody, 'Time');
  try
    vResult := TJSONObject(vRoot).GetValue('result');
    if not(vResult is TJSONObject) or
      not TryStrToInt64(DoText(TJSONObject(vResult), 'unixtime'), vSeconds) then
      raise EsgcTraderKrakenVenue.Create('Kraken Time: no unixtime');
    Result := vSeconds * 1000;
  finally
    vRoot.Free;
  end;
end;

function DoFloat(const aText: string; out aValue: Double): Boolean;
begin
  aValue := 0;
  Result := (aText <> '') and sgcTraderJSONScanToDouble(PChar(aText),
    Length(aText), aValue);
end;

function sgcTraderKrakenParseOHLC(const aBody: string; out aLast: Int64)
  : TArray<TsgcTraderCandle>;
var
  vRoot, vResult: TJSONValue;
  vRows, vRow: TJSONArray;
  vCandle: TsgcTraderCandle;
  vTime: Int64;
  i, j: Integer;
begin
  Result := nil;
  aLast := 0;
  vRoot := DoParseRoot(aBody, 'OHLC');
  try
    vResult := TJSONObject(vRoot).GetValue('result');
    if not(vResult is TJSONObject) then
      raise EsgcTraderKrakenVenue.Create('Kraken OHLC: no result');
    for i := 0 to TJSONObject(vResult).Count - 1 do
    begin
      if TJSONObject(vResult).Pairs[i].JsonString.Value = 'last' then
      begin
        TryStrToInt64(TJSONObject(vResult).Pairs[i].JsonValue.Value, aLast);
        Continue;
      end;
      if not(TJSONObject(vResult).Pairs[i].JsonValue is TJSONArray) then
        Continue;
      vRows := TJSONArray(TJSONObject(vResult).Pairs[i].JsonValue);
      for j := 0 to vRows.Count - 1 do
      begin
        if not(vRows.Items[j] is TJSONArray) then
          Continue;
        vRow := TJSONArray(vRows.Items[j]);
        vCandle := Default (TsgcTraderCandle);
        if (vRow.Count < 7) or not TryStrToInt64(vRow.Items[0].Value, vTime) or
          not(DoFloat(vRow.Items[1].Value, vCandle.Open) and
          DoFloat(vRow.Items[2].Value, vCandle.High) and
          DoFloat(vRow.Items[3].Value, vCandle.Low) and
          DoFloat(vRow.Items[4].Value, vCandle.Close) and
          DoFloat(vRow.Items[6].Value, vCandle.Volume)) then
          Continue;
        vCandle.OpenTime := vTime * 1000;
        vCandle.Closed := True;
        Result := Result + [vCandle];
      end;
    end;
    // ... the last row is the current bar, always present and still open
    if Length(Result) > 0 then
      Result[High(Result)].Closed := False;
  finally
    vRoot.Free;
  end;
end;

{ WS v2 (fast scanner) }

function DoChannelOf(const aName: TsgcTraderJSONScanRange)
  : TsgcTraderKrakenChannel;
begin
  if aName.Match('book') then
    Result := kchBook
  else if aName.Match('trade') then
    Result := kchTrade
  else if aName.Match('ticker') then
    Result := kchTicker
  else if aName.Match('ohlc') then
    Result := kchOHLC
  else if aName.Match('heartbeat') then
    Result := kchHeartbeat
  else if aName.Match('status') then
    Result := kchStatus
  else if aName.Match('instrument') then
    Result := kchInstrument
  else
    Result := kchOther;
end;

{ the symbol member of the object at the cursor (the object is consumed) }
function DoObjectSymbol(var aScan: TsgcTraderJSONScan;
  var aSymbol: string): Boolean;
var
  vFirst: Boolean;
  vKey, vText: TsgcTraderJSONScanRange;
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
    if vKey.Match('symbol') and (aSymbol = '') then
    begin
      if not aScan.ReadString(vText) then
        Exit;
      aSymbol := vText.ToString;
    end
    else if not aScan.SkipValue then
      Exit;
  until False;
  Result := True;
end;

{ data array: the symbol of its first item }
function DoDataSymbol(var aScan: TsgcTraderJSONScan;
  var aSymbol: string): Boolean;
var
  vFirst: Boolean;
  vIndex: Integer;
begin
  Result := False;
  if not aScan.BeginArray then
    Exit;
  vFirst := True;
  vIndex := 0;
  repeat
    case aScan.NextElement(vFirst) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vIndex = 0 then
    begin
      if not DoObjectSymbol(aScan, aSymbol) then
        Exit;
    end
    else if not aScan.SkipValue then
      Exit;
    Inc(vIndex);
  until False;
  Result := True;
end;

function sgcTraderKrakenRoute(const aRaw: string;
  out aRoute: TsgcTraderKrakenRoute): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey, vText: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
begin
  Result := False;
  aRoute := Default (TsgcTraderKrakenRoute);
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
      if vOK then
        aRoute.Channel := DoChannelOf(vText);
    end
    else if vKey.Match('type') then
    begin
      vOK := vScan.ReadString(vText);
      if vOK then
        aRoute.IsSnapshot := vText.Match('snapshot');
    end
    else if vKey.Match('method') then
    begin
      vOK := vScan.ReadString(vText);
      if vOK then
        aRoute.Method := vText.ToString;
    end
    else if vKey.Match('success') then
      vOK := vScan.ReadBoolean(aRoute.Success)
    else if vKey.Match('error') then
    begin
      vOK := vScan.ReadText(vText);
      if vOK then
        aRoute.Error := vText.ToString;
    end
    else if vKey.Match('symbol') then
    begin
      vOK := vScan.ReadString(vText);
      if vOK then
        aRoute.Symbol := vText.ToString;
    end
    else if vKey.Match('result') and (aRoute.Method <> '') then
      vOK := DoObjectSymbol(vScan, aRoute.Symbol)
    else if vKey.Match('data') and
      (aRoute.Channel in [kchBook, kchTrade, kchTicker, kchOHLC]) then
      vOK := DoDataSymbol(vScan, aRoute.Symbol)
    else
      vOK := vScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := vScan.Finish;
end;

{ exact ticks: the plain decimal text first, an exponent through a decimal }
function DoTicks(const aText: TsgcTraderJSONScanRange;
  const aGrid: TsgcTraderJSONScanGrid; const aStep: TsgcTraderDecimal;
  out aTicks: Int64): Boolean;
var
  vValue: TsgcTraderDecimal;
begin
  Result := aText.TryToTicks(aGrid, aTicks);
  if not Result then
    Result := aText.TryToDecimal(vValue) and vValue.TryToTicks(aStep, aTicks);
end;

function DoReadLevels(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderKrakenMarket;
  var aLevels: TArray<TsgcTraderBookLevel>; var aCount: Integer): Boolean;
var
  vFirst, vField, vPrice, vQty: Boolean;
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
    if aCount >= Length(aLevels) then
      SetLength(aLevels, 2 * aCount + 16);
    if not aScan.BeginObject then
      Exit;
    vPrice := False;
    vQty := False;
    vField := True;
    repeat
      case aScan.NextMember(vField, vKey) of
        jssError:
          Exit;
        jssEnd:
          Break;
      end;
      if vKey.Match('price') then
      begin
        if not(aScan.ReadText(vText) and DoTicks(vText, aMarket.PriceGrid,
          aMarket.PriceStep, aLevels[aCount].PriceTicks)) then
          Exit;
        vPrice := True;
      end
      else if vKey.Match('qty') then
      begin
        if not(aScan.ReadText(vText) and DoTicks(vText, aMarket.QtyGrid,
          aMarket.QtyStep, aLevels[aCount].QtyLots)) then
          Exit;
        vQty := True;
      end
      else if not aScan.SkipValue then
        Exit;
    until False;
    if not(vPrice and vQty) then
      Exit;
    Inc(aCount);
  until False;
  Result := True;
end;

function DoReadBookItem(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderKrakenMarket;
  var aBook: TsgcTraderKrakenBookUpdate): Boolean;
var
  vFirst, vOK: Boolean;
  vKey, vText: TsgcTraderJSONScanRange;
  vValue: Int64;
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
    if vKey.Match('symbol') then
      vOK := aScan.ReadString(vText) and vText.Match(aMarket.Symbol)
    else if vKey.Match('bids') then
      vOK := DoReadLevels(aScan, aMarket, aBook.Bids, aBook.BidCount)
    else if vKey.Match('asks') then
      vOK := DoReadLevels(aScan, aMarket, aBook.Asks, aBook.AskCount)
    else if vKey.Match('checksum') then
    begin
      vOK := aScan.ReadInt64(vValue) and (vValue >= 0) and
        (vValue <= High(Cardinal));
      if vOK then
      begin
        aBook.Checksum := Cardinal(vValue);
        aBook.HasChecksum := True;
      end;
    end
    else if vKey.Match('timestamp') then
      vOK := aScan.ReadString(vText) and sgcTraderKrakenParseTime
        (vText.ToString, aBook.Time)
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := True;
end;

function sgcTraderKrakenParseBook(const aRaw: string;
  const aMarket: TsgcTraderKrakenMarket;
  var aBook: TsgcTraderKrakenBookUpdate): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey, vText: TsgcTraderJSONScanRange;
  vFirst, vItem, vOK: Boolean;
  vCount: Integer;
begin
  Result := False;
  aBook.BidCount := 0;
  aBook.AskCount := 0;
  aBook.Checksum := 0;
  aBook.HasChecksum := False;
  aBook.Time := 0;
  aBook.IsSnapshot := False;
  vCount := 0;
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
    if vKey.Match('type') then
    begin
      vOK := vScan.ReadString(vText);
      if vOK then
        aBook.IsSnapshot := vText.Match('snapshot');
    end
    else if vKey.Match('data') then
    begin
      vOK := vScan.BeginArray;
      vItem := True;
      while vOK do
      begin
        case vScan.NextElement(vItem) of
          jssError:
            Exit;
          jssEnd:
            Break;
        end;
        Inc(vCount);
        // ... one symbol per book message: a second item is not expected
        if (vCount > 1) or not DoReadBookItem(vScan, aMarket, aBook) then
          Exit;
      end;
    end
    else
      vOK := vScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := (vCount = 1) and vScan.Finish;
end;

function DoReadDecimal(var aScan: TsgcTraderJSONScan;
  out aValue: TsgcTraderDecimal): Boolean;
var
  vText: TsgcTraderJSONScanRange;
begin
  Result := aScan.ReadText(vText) and vText.TryToDecimal(aValue);
end;

function DoReadDouble(var aScan: TsgcTraderJSONScan;
  out aValue: Double): Boolean;
var
  vText: TsgcTraderJSONScanRange;
begin
  Result := aScan.ReadText(vText) and vText.TryToDouble(aValue);
end;

function DoReadTime(var aScan: TsgcTraderJSONScan; out aMs: Int64): Boolean;
var
  vText: TsgcTraderJSONScanRange;
begin
  Result := aScan.ReadString(vText) and sgcTraderKrakenParseTime
    (vText.ToString, aMs);
end;

function sgcTraderKrakenParseTrades(const aRaw: string;
  const aMarket: TsgcTraderKrakenMarket;
  out aTrades: TArray<TsgcTraderTrade>): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey, vText: TsgcTraderJSONScanRange;
  vFirst, vItem, vField, vOK, vMine: Boolean;
  vTrade: TsgcTraderTrade;
  vId: Int64;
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
    if not vKey.Match('data') then
    begin
      if not vScan.SkipValue then
        Exit;
      Continue;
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
      if not vScan.BeginObject then
        Exit;
      vTrade := Default (TsgcTraderTrade);
      vTrade.Symbol := aMarket.Symbol;
      vMine := False;
      vField := True;
      repeat
        case vScan.NextMember(vField, vKey) of
          jssError:
            Exit;
          jssEnd:
            Break;
        end;
        if vKey.Match('symbol') then
        begin
          vOK := vScan.ReadString(vText);
          vMine := vOK and vText.Match(aMarket.Symbol);
        end
        else if vKey.Match('side') then
        begin
          vOK := vScan.ReadString(vText);
          if vText.Match('sell') then
            vTrade.Side := tsSell
          else
            vTrade.Side := tsBuy;
        end
        else if vKey.Match('price') then
          vOK := DoReadDecimal(vScan, vTrade.Price)
        else if vKey.Match('qty') then
          vOK := DoReadDecimal(vScan, vTrade.Qty)
        else if vKey.Match('trade_id') then
        begin
          vOK := vScan.ReadInt64(vId);
          if vOK then
            vTrade.TradeId := IntToStr(vId);
        end
        else if vKey.Match('timestamp') then
          vOK := DoReadTime(vScan, vTrade.Time)
        else
          vOK := vScan.SkipValue;
        if not vOK then
          Exit;
      until False;
      if vMine then
        aTrades := aTrades + [vTrade];
    until False;
  until False;
  Result := vScan.Finish;
end;

function sgcTraderKrakenParseTicker(const aRaw: string;
  const aMarket: TsgcTraderKrakenMarket; var aTicker: TsgcTraderTicker)
  : Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey, vText: TsgcTraderJSONScanRange;
  vFirst, vItem, vField, vOK, vMine, vFound: Boolean;
  vTicker: TsgcTraderTicker;
  vVolume, vVwap: Double;
begin
  Result := False;
  vFound := False;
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
    if not vKey.Match('data') then
    begin
      if not vScan.SkipValue then
        Exit;
      Continue;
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
      if not vScan.BeginObject then
        Exit;
      vTicker := aTicker;
      vVolume := -1;
      vVwap := -1;
      vMine := False;
      vField := True;
      repeat
        case vScan.NextMember(vField, vKey) of
          jssError:
            Exit;
          jssEnd:
            Break;
        end;
        if vKey.Match('symbol') then
        begin
          vOK := vScan.ReadString(vText);
          vMine := vOK and vText.Match(aMarket.Symbol);
        end
        else if vKey.Match('bid') then
          vOK := DoReadDouble(vScan, vTicker.Bid)
        else if vKey.Match('bid_qty') then
          vOK := DoReadDouble(vScan, vTicker.BidQty)
        else if vKey.Match('ask') then
          vOK := DoReadDouble(vScan, vTicker.Ask)
        else if vKey.Match('ask_qty') then
          vOK := DoReadDouble(vScan, vTicker.AskQty)
        else if vKey.Match('last') then
          vOK := DoReadDouble(vScan, vTicker.Last)
        else if vKey.Match('volume') then
          vOK := DoReadDouble(vScan, vVolume)
        else if vKey.Match('vwap') then
          vOK := DoReadDouble(vScan, vVwap)
        else if vKey.Match('low') then
          vOK := DoReadDouble(vScan, vTicker.Low24h)
        else if vKey.Match('high') then
          vOK := DoReadDouble(vScan, vTicker.High24h)
        else if vKey.Match('change_pct') then
          vOK := DoReadDouble(vScan, vTicker.Change24hPct)
        else if vKey.Match('timestamp') then
          vOK := DoReadTime(vScan, vTicker.Time)
        else
          vOK := vScan.SkipValue;
        if not vOK then
          Exit;
      until False;
      if vMine then
      begin
        if vVolume >= 0 then
          vTicker.Volume24h := vVolume;
        // ... quote volume: base volume at the 24 h volume weighted price
        if (vVolume >= 0) and (vVwap >= 0) then
          vTicker.QuoteVolume24h := vVolume * vVwap;
        vTicker.Symbol := aMarket.Symbol;
        aTicker := vTicker;
        vFound := True;
      end;
    until False;
  until False;
  Result := vScan.Finish and vFound;
end;

function sgcTraderKrakenParseCandles(const aRaw: string;
  const aMarket: TsgcTraderKrakenMarket; out aInterval: TsgcTraderInterval;
  out aCandles: TArray<TsgcTraderCandle>): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey, vText: TsgcTraderJSONScanRange;
  vFirst, vItem, vField, vOK, vMine, vKnown: Boolean;
  vCandle: TsgcTraderCandle;
  vMinutes: Int64;
  vInterval: TsgcTraderInterval;
begin
  Result := False;
  aCandles := nil;
  aInterval := ti1m;
  vKnown := False;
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
    if not vKey.Match('data') then
    begin
      if not vScan.SkipValue then
        Exit;
      Continue;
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
      if not vScan.BeginObject then
        Exit;
      vCandle := Default (TsgcTraderCandle);
      vMinutes := 0;
      vMine := False;
      vField := True;
      repeat
        case vScan.NextMember(vField, vKey) of
          jssError:
            Exit;
          jssEnd:
            Break;
        end;
        if vKey.Match('symbol') then
        begin
          vOK := vScan.ReadString(vText);
          vMine := vOK and vText.Match(aMarket.Symbol);
        end
        else if vKey.Match('open') then
          vOK := DoReadDouble(vScan, vCandle.Open)
        else if vKey.Match('high') then
          vOK := DoReadDouble(vScan, vCandle.High)
        else if vKey.Match('low') then
          vOK := DoReadDouble(vScan, vCandle.Low)
        else if vKey.Match('close') then
          vOK := DoReadDouble(vScan, vCandle.Close)
        else if vKey.Match('volume') then
          vOK := DoReadDouble(vScan, vCandle.Volume)
        else if vKey.Match('interval_begin') then
          vOK := DoReadTime(vScan, vCandle.OpenTime)
        else if vKey.Match('interval') then
          vOK := vScan.ReadInt64(vMinutes)
        else
          vOK := vScan.SkipValue;
        if not vOK then
          Exit;
      until False;
      if not vMine then
        Continue;
      if not sgcTraderKrakenTryMinutesToInterval(Integer(vMinutes), vInterval)
        or (vKnown and (vInterval <> aInterval)) then
        Exit;
      aInterval := vInterval;
      vKnown := True;
      aCandles := aCandles + [vCandle];
    until False;
  until False;
  Result := vScan.Finish and vKnown;
end;

{ checksum text }

function sgcTraderKrakenLevelText(const aValue: string;
  aPrecision: Integer): string;
var
  vValue: TsgcTraderDecimal;
  i: Integer;
begin
  Result := '';
  if not DoDecimal(aValue, vValue) then
    Exit;
  Result := StringReplace(vValue.ToStringScale(aPrecision), '.', '', []);
  i := 1;
  while (i <= Length(Result)) and (Result[i] = '0') do
    Inc(i);
  Result := Copy(Result, i, MaxInt);
end;

function sgcTraderKrakenChecksumText(const aAsks,
  aBids: array of TsgcTraderKrakenTextLevel;
  aPricePrecision, aQtyPrecision: Integer): string;
var
  i: Integer;
begin
  Result := '';
  for i := 0 to High(aAsks) do
  begin
    if i >= CS_SGCTRADER_KRAKEN_CHECKSUM_DEPTH then
      Break;
    Result := Result + sgcTraderKrakenLevelText(aAsks[i].Price, aPricePrecision)
      + sgcTraderKrakenLevelText(aAsks[i].Qty, aQtyPrecision);
  end;
  for i := 0 to High(aBids) do
  begin
    if i >= CS_SGCTRADER_KRAKEN_CHECKSUM_DEPTH then
      Break;
    Result := Result + sgcTraderKrakenLevelText(aBids[i].Price, aPricePrecision)
      + sgcTraderKrakenLevelText(aBids[i].Qty, aQtyPrecision);
  end;
end;

{ private half (System.JSON: not a hot path) }

const
  CS_KRAKEN_LEGACY_ASSETS =
    ',XXBT,XETH,XXRP,XLTC,XXLM,XXMR,XZEC,XETC,XMLN,XREP,XXDG,XNMC,XICN,XDAO,' +
    'XXVN,ZUSD,ZEUR,ZGBP,ZCAD,ZJPY,ZAUD,ZKRW,';

function DoNumText(aObject: TJSONObject; const aName: string): string;
var
  vText: string;
begin
  Result := DoText(aObject, aName);
  if (Result <> '') and sgcTraderKrakenNumberText(Result, vText) then
    Result := vText;
end;

{ unix seconds with a fraction ("1688666559.8974") to ms }
function DoSecondsMs(const aText: string): Int64;
var
  vPos: Integer;
  vSeconds: Int64;
  vFrac: string;
begin
  Result := 0;
  vPos := Pos('.', aText);
  if vPos = 0 then
    vPos := Length(aText) + 1;
  if not TryStrToInt64(Copy(aText, 1, vPos - 1), vSeconds) then
    Exit;
  vFrac := Copy(Copy(aText, vPos + 1, 3) + '000', 1, 3);
  Result := vSeconds * 1000 + StrToIntDef(vFrac, 0);
end;

function DoDec(const aText: string; var aValue: TsgcTraderDecimal): Boolean;
var
  vValue: TsgcTraderDecimal;
begin
  Result := (aText <> '') and TsgcTraderDecimal.TryParse(aText, vValue);
  if Result then
    aValue := vValue;
end;

function DoParseObject(const aRaw: string): TJSONObject;
var
  vValue: TJSONValue;
begin
  vValue := TJSONObject.ParseJSONValue(aRaw);
  if vValue is TJSONObject then
    Result := TJSONObject(vValue)
  else
  begin
    vValue.Free;
    Result := nil;
  end;
end;

function sgcTraderKrakenPrivateKind(const aRaw: string)
  : TsgcTraderKrakenPrivateKind;
var
  vRoot: TJSONObject;
  vChannel: string;
begin
  Result := kpkNone;
  vRoot := DoParseObject(aRaw);
  if vRoot = nil then
    Exit;
  try
    vChannel := DoText(vRoot, 'channel');
    if vChannel = 'executions' then
      Result := kpkExecutions
    else if vChannel = 'balances' then
      Result := kpkBalances
    else if (vChannel = '') and (DoText(vRoot, 'method') <> '') then
      Result := kpkAnswer
    else
      Result := kpkOther;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKrakenParseExecutions(const aRaw: string;
  out aExecs: TsgcTraderKrakenExecs): Boolean;
var
  vRoot, vItem, vFee: TJSONObject;
  vData, vFees: TJSONValue;
  vExec: TsgcTraderKrakenExec;
  vMs: Int64;
  i: Integer;
begin
  aExecs.Items := nil;
  aExecs.IsSnapshot := False;
  aExecs.Sequence := 0;
  Result := False;
  vRoot := DoParseObject(aRaw);
  if vRoot = nil then
    Exit;
  try
    if DoText(vRoot, 'channel') <> 'executions' then
      Exit;
    aExecs.IsSnapshot := DoText(vRoot, 'type') = 'snapshot';
    aExecs.Sequence := StrToInt64Def(DoText(vRoot, 'sequence'), 0);
    vData := vRoot.GetValue('data');
    if not(vData is TJSONArray) then
      Exit;
    for i := 0 to TJSONArray(vData).Count - 1 do
    begin
      if not(TJSONArray(vData).Items[i] is TJSONObject) then
        Continue;
      vItem := TJSONObject(TJSONArray(vData).Items[i]);
      vExec := Default (TsgcTraderKrakenExec);
      vExec.ExecType := DoText(vItem, 'exec_type');
      vExec.Status := DoText(vItem, 'order_status');
      vExec.OrderId := DoText(vItem, 'order_id');
      vExec.ClOrdId := DoText(vItem, 'cl_ord_id');
      vExec.Symbol := DoText(vItem, 'symbol');
      vExec.Side := DoText(vItem, 'side');
      vExec.OrderType := DoText(vItem, 'order_type');
      vExec.TimeInForce := DoText(vItem, 'time_in_force');
      vExec.LimitPrice := DoNumText(vItem, 'limit_price');
      vExec.OrderQty := DoNumText(vItem, 'order_qty');
      vExec.CumQty := DoNumText(vItem, 'cum_qty');
      vExec.AvgPrice := DoNumText(vItem, 'avg_price');
      vExec.PostOnly := DoText(vItem, 'post_only');
      vExec.Reason := DoText(vItem, 'reason');
      vExec.ExecId := DoText(vItem, 'exec_id');
      vExec.LastQty := DoNumText(vItem, 'last_qty');
      vExec.LastPrice := DoNumText(vItem, 'last_price');
      vExec.Liquidity := DoText(vItem, 'liquidity_ind');
      vFees := vItem.GetValue('fees');
      // ... "currently the fees are expressed in the quote currency only"
      if (vFees is TJSONArray) and (TJSONArray(vFees).Count > 0) and
        (TJSONArray(vFees).Items[0] is TJSONObject) then
      begin
        vFee := TJSONObject(TJSONArray(vFees).Items[0]);
        vExec.FeeAsset := DoText(vFee, 'asset');
        vExec.FeeQty := DoNumText(vFee, 'qty');
      end;
      if sgcTraderKrakenParseTime(DoText(vItem, 'timestamp'), vMs) then
        vExec.Time := vMs;
      aExecs.Items := aExecs.Items + [vExec];
    end;
    Result := True;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKrakenParseBalances(const aRaw: string;
  out aBalances: TArray<TsgcTraderBalance>): Boolean;
var
  vRoot, vItem, vWallet: TJSONObject;
  vData, vWallets: TJSONValue;
  vBalance: TsgcTraderBalance;
  vValue: TsgcTraderDecimal;
  vSpot: Boolean;
  i, j: Integer;
begin
  aBalances := nil;
  Result := False;
  vRoot := DoParseObject(aRaw);
  if vRoot = nil then
    Exit;
  try
    if DoText(vRoot, 'channel') <> 'balances' then
      Exit;
    vData := vRoot.GetValue('data');
    if not(vData is TJSONArray) then
      Exit;
    for i := 0 to TJSONArray(vData).Count - 1 do
    begin
      if not(TJSONArray(vData).Items[i] is TJSONObject) then
        Continue;
      vItem := TJSONObject(TJSONArray(vData).Items[i]);
      vBalance.Asset := DoText(vItem, 'asset');
      vBalance.Free := TsgcTraderDecimal.Zero;
      vBalance.Locked := TsgcTraderDecimal.Zero;
      if vBalance.Asset = '' then
        Continue;
      vWallets := vItem.GetValue('wallets');
      if vWallets is TJSONArray then
      begin
        // ... snapshot: the spot wallets (earn wallets cannot trade)
        vSpot := False;
        for j := 0 to TJSONArray(vWallets).Count - 1 do
          if TJSONArray(vWallets).Items[j] is TJSONObject then
          begin
            vWallet := TJSONObject(TJSONArray(vWallets).Items[j]);
            vValue := TsgcTraderDecimal.Zero;
            if (DoText(vWallet, 'type') = 'spot') and
              DoDec(DoNumText(vWallet, 'balance'), vValue) then
            begin
              vBalance.Free := vBalance.Free + vValue;
              vSpot := True;
            end;
          end;
        if not vSpot then
          Continue;
      end
      else
      begin
        // ... update: the balance after the ledger entry of a spot wallet
        if (DoText(vItem, 'wallet_type') <> '') and
          (DoText(vItem, 'wallet_type') <> 'spot') then
          Continue;
        if not DoDec(DoNumText(vItem, 'balance'), vBalance.Free) then
          Continue;
      end;
      aBalances := aBalances + [vBalance];
    end;
    Result := True;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKrakenParseAnswer(const aRaw: string;
  out aAnswer: TsgcTraderKrakenAnswer): Boolean;
var
  vRoot: TJSONObject;
  vResult, vSuccess: TJSONValue;
begin
  aAnswer := Default (TsgcTraderKrakenAnswer);
  Result := False;
  vRoot := DoParseObject(aRaw);
  if vRoot = nil then
    Exit;
  try
    aAnswer.Method := DoText(vRoot, 'method');
    if aAnswer.Method = '' then
      Exit;
    aAnswer.ReqId := StrToInt64Def(DoText(vRoot, 'req_id'), 0);
    vSuccess := vRoot.GetValue('success');
    aAnswer.Success := vSuccess is TJSONTrue;
    aAnswer.Error := DoText(vRoot, 'error');
    vResult := vRoot.GetValue('result');
    if vResult is TJSONObject then
    begin
      aAnswer.Channel := DoText(TJSONObject(vResult), 'channel');
      aAnswer.OrderId := DoText(TJSONObject(vResult), 'order_id');
      aAnswer.ClOrdId := DoText(TJSONObject(vResult), 'cl_ord_id');
      aAnswer.AmendId := DoText(TJSONObject(vResult), 'amend_id');
      aAnswer.Count := StrToIntDef(DoText(TJSONObject(vResult), 'count'), 0);
    end;
    Result := True;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKrakenParseToken(const aBody: string;
  out aExpiresS: Integer): string;
var
  vRoot, vResult: TJSONValue;
begin
  vRoot := DoParseRoot(aBody, 'GetWebSocketsToken');
  try
    vResult := TJSONObject(vRoot).GetValue('result');
    Result := '';
    aExpiresS := 0;
    if vResult is TJSONObject then
    begin
      Result := DoText(TJSONObject(vResult), 'token');
      aExpiresS := StrToIntDef(DoText(TJSONObject(vResult), 'expires'), 0);
    end;
    if Result = '' then
      raise EsgcTraderKrakenVenue.Create('Kraken GetWebSocketsToken: no token');
  finally
    vRoot.Free;
  end;
end;

function DoRestStatus(const aStatus, aVolExec: string): string;
var
  vFilled: TsgcTraderDecimal;
begin
  vFilled := TsgcTraderDecimal.Zero;
  if aStatus = 'pending' then
    Result := 'pending_new'
  else if aStatus = 'open' then
  begin
    if DoDec(aVolExec, vFilled) and (vFilled.Sign > 0) then
      Result := 'partially_filled'
    else
      Result := 'new';
  end
  else if aStatus = 'closed' then
    Result := 'filled'
  else
    // ... canceled, expired
    Result := aStatus;
end;

function sgcTraderKrakenParseRestOrders(const aBody: string)
  : TArray<TsgcTraderKrakenExec>;
var
  vRoot, vResult, vOpen, vTrades: TJSONValue;
  vItem, vDescr: TJSONObject;
  vPair: TJSONPair;
  vExec: TsgcTraderKrakenExec;
  i, j: Integer;
begin
  Result := nil;
  vRoot := DoParseRoot(aBody, 'Orders');
  try
    vResult := TJSONObject(vRoot).GetValue('result');
    if not(vResult is TJSONObject) then
      Exit;
    vOpen := TJSONObject(vResult).GetValue('open');
    if vOpen is TJSONObject then
      vResult := vOpen;
    for i := 0 to TJSONObject(vResult).Count - 1 do
    begin
      vPair := TJSONObject(vResult).Pairs[i];
      if not(vPair.JsonValue is TJSONObject) then
        Continue;
      vItem := TJSONObject(vPair.JsonValue);
      vExec := Default (TsgcTraderKrakenExec);
      vExec.OrderId := vPair.JsonString.Value;
      vExec.ClOrdId := DoText(vItem, 'cl_ord_id');
      vExec.Status := DoRestStatus(DoText(vItem, 'status'),
        DoText(vItem, 'vol_exec'));
      vExec.OrderQty := DoText(vItem, 'vol');
      vExec.CumQty := DoText(vItem, 'vol_exec');
      vExec.AvgPrice := DoText(vItem, 'price');
      vExec.Reason := DoText(vItem, 'reason');
      vExec.Time := DoSecondsMs(DoText(vItem, 'opentm'));
      if Pos('post', DoText(vItem, 'oflags')) > 0 then
        vExec.PostOnly := 'true'
      else
        vExec.PostOnly := 'false';
      if vItem.GetValue('descr') is TJSONObject then
      begin
        vDescr := TJSONObject(vItem.GetValue('descr'));
        vExec.Pair := DoText(vDescr, 'pair');
        vExec.Side := DoText(vDescr, 'type');
        vExec.OrderType := DoText(vDescr, 'ordertype');
        // ... price is the limit of a limit order, price2 the limit of a
        // ... stop-loss-limit or take-profit-limit order
        if vExec.OrderType = 'limit' then
          vExec.LimitPrice := DoText(vDescr, 'price')
        else if EndsStr('-limit', vExec.OrderType) then
          vExec.LimitPrice := DoText(vDescr, 'price2');
      end;
      vTrades := vItem.GetValue('trades');
      if vTrades is TJSONArray then
        for j := 0 to TJSONArray(vTrades).Count - 1 do
          vExec.TradeIds := vExec.TradeIds +
            [TJSONArray(vTrades).Items[j].Value];
      Result := Result + [vExec];
    end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKrakenParseRestTrades(const aBody: string)
  : TArray<TsgcTraderKrakenExec>;
var
  vRoot, vResult: TJSONValue;
  vItem: TJSONObject;
  vPair: TJSONPair;
  vExec: TsgcTraderKrakenExec;
  i: Integer;
begin
  Result := nil;
  vRoot := DoParseRoot(aBody, 'QueryTrades');
  try
    vResult := TJSONObject(vRoot).GetValue('result');
    if not(vResult is TJSONObject) then
      Exit;
    for i := 0 to TJSONObject(vResult).Count - 1 do
    begin
      vPair := TJSONObject(vResult).Pairs[i];
      if not(vPair.JsonValue is TJSONObject) then
        Continue;
      vItem := TJSONObject(vPair.JsonValue);
      vExec := Default (TsgcTraderKrakenExec);
      vExec.ExecType := 'trade';
      vExec.ExecId := vPair.JsonString.Value;
      vExec.OrderId := DoText(vItem, 'ordertxid');
      vExec.Pair := DoText(vItem, 'pair');
      vExec.Side := DoText(vItem, 'type');
      vExec.LastPrice := DoText(vItem, 'price');
      vExec.LastQty := DoText(vItem, 'vol');
      vExec.FeeQty := DoText(vItem, 'fee');
      if DoText(vItem, 'maker') = 'true' then
        vExec.Liquidity := 'm'
      else if DoText(vItem, 'maker') = 'false' then
        vExec.Liquidity := 't';
      vExec.Time := DoSecondsMs(DoText(vItem, 'time'));
      Result := Result + [vExec];
    end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKrakenRestAsset(const aCode: string): string;
begin
  if (Length(aCode) = 4) and
    (Pos(',' + aCode + ',', CS_KRAKEN_LEGACY_ASSETS) > 0) then
    Result := sgcTraderKrakenAssetName(Copy(aCode, 2, 3))
  else
    Result := sgcTraderKrakenAssetName(aCode);
end;

function sgcTraderKrakenParseRestBalance(const aBody: string)
  : TArray<TsgcTraderBalance>;
var
  vRoot, vResult: TJSONValue;
  vPair: TJSONPair;
  vBalance: TsgcTraderBalance;
  i: Integer;
begin
  Result := nil;
  vRoot := DoParseRoot(aBody, 'Balance');
  try
    vResult := TJSONObject(vRoot).GetValue('result');
    if not(vResult is TJSONObject) then
      Exit;
    for i := 0 to TJSONObject(vResult).Count - 1 do
    begin
      vPair := TJSONObject(vResult).Pairs[i];
      if Pos('.', vPair.JsonString.Value) > 0 then
        Continue;
      vBalance.Asset := sgcTraderKrakenRestAsset(vPair.JsonString.Value);
      vBalance.Free := TsgcTraderDecimal.Zero;
      vBalance.Locked := TsgcTraderDecimal.Zero;
      if DoDec(vPair.JsonValue.Value, vBalance.Free) then
        Result := Result + [vBalance];
    end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKrakenOrderStatus(const aStatus: string;
  out aValue: TsgcTraderOrderStatus): Boolean;
begin
  Result := True;
  if aStatus = 'pending_new' then
    aValue := tosPendingNew
  else if aStatus = 'new' then
    aValue := tosNew
  else if aStatus = 'partially_filled' then
    aValue := tosPartiallyFilled
  else if aStatus = 'filled' then
    aValue := tosFilled
  else if aStatus = 'canceled' then
    aValue := tosCanceled
  else if aStatus = 'expired' then
    aValue := tosExpired
  else
  begin
    aValue := tosUnknown;
    Result := False;
  end;
end;

function sgcTraderKrakenMergeExec(const aExec: TsgcTraderKrakenExec;
  var aOrder: TsgcTraderOrder; out aFill: TsgcTraderFill): Boolean;
var
  vStatus: TsgcTraderOrderStatus;
begin
  if aExec.OrderId <> '' then
    aOrder.ExchangeOrderId := aExec.OrderId;
  if aExec.Symbol <> '' then
    aOrder.Symbol := aExec.Symbol;
  if aExec.Side = 'buy' then
    aOrder.Side := tsBuy
  else if aExec.Side = 'sell' then
    aOrder.Side := tsSell;
  if aExec.OrderType = 'market' then
    aOrder.OrderType := totMarket
  else if aExec.OrderType = 'limit' then
    aOrder.OrderType := totLimit
  else if aExec.OrderType = 'stop-loss' then
    aOrder.OrderType := totStopMarket
  else if aExec.OrderType = 'stop-loss-limit' then
    aOrder.OrderType := totStopLimit
  else if aExec.OrderType = 'take-profit' then
    aOrder.OrderType := totTakeProfitMarket
  else if aExec.OrderType = 'take-profit-limit' then
    aOrder.OrderType := totTakeProfitLimit;
  if SameText(aExec.TimeInForce, 'IOC') then
    aOrder.TimeInForce := ttfIOC
  else if SameText(aExec.TimeInForce, 'FOK') then
    aOrder.TimeInForce := ttfFOK
  else if SameText(aExec.TimeInForce, 'GTC') and
    (aOrder.TimeInForce <> ttfPostOnly) then
    aOrder.TimeInForce := ttfGTC;
  if aExec.PostOnly = 'true' then
    aOrder.TimeInForce := ttfPostOnly
  else if (aExec.PostOnly = 'false') and (aOrder.TimeInForce = ttfPostOnly) then
    aOrder.TimeInForce := ttfGTC;
  DoDec(aExec.LimitPrice, aOrder.Price);
  DoDec(aExec.OrderQty, aOrder.Qty);
  DoDec(aExec.CumQty, aOrder.FilledQty);
  DoDec(aExec.AvgPrice, aOrder.AvgFillPrice);
  if sgcTraderKrakenOrderStatus(aExec.Status, vStatus) then
    aOrder.Status := vStatus;
  if aExec.Time > 0 then
  begin
    if aOrder.CreateTime = 0 then
      aOrder.CreateTime := aExec.Time;
    aOrder.UpdateTime := aExec.Time;
  end;
  if (aExec.Reason <> '') and (aOrder.Status in [tosCanceled, tosExpired]) then
    aOrder.RejectReason := aExec.Reason;
  aFill := Default (TsgcTraderFill);
  Result := (aExec.ExecType = 'trade') and (aExec.ExecId <> '');
  if not Result then
    Exit;
  aFill.TradeId := aExec.ExecId;
  aFill.ExchangeOrderId := aOrder.ExchangeOrderId;
  aFill.ClientOrderId := aOrder.ClientOrderId;
  aFill.Symbol := aOrder.Symbol;
  aFill.Side := aOrder.Side;
  if aExec.Side = 'buy' then
    aFill.Side := tsBuy
  else if aExec.Side = 'sell' then
    aFill.Side := tsSell;
  aFill.Price := TsgcTraderDecimal.Zero;
  aFill.Qty := TsgcTraderDecimal.Zero;
  aFill.Fee := TsgcTraderDecimal.Zero;
  DoDec(aExec.LastPrice, aFill.Price);
  DoDec(aExec.LastQty, aFill.Qty);
  DoDec(aExec.FeeQty, aFill.Fee);
  aFill.FeeAsset := aExec.FeeAsset;
  aFill.IsMaker := aExec.Liquidity = 'm';
  aFill.Time := aExec.Time;
end;

function sgcTraderKrakenPrivateSubscribe(const aChannel, aToken: string;
  aReqId: Integer): string;
begin
  Result := '{"method":"subscribe","params":{"channel":"' + aChannel + '",';
  if aChannel = 'executions' then
    Result := Result + '"snap_orders":true,"snap_trades":true,'
  else
    Result := Result + '"snapshot":true,';
  Result := Result + '"token":"' + aToken + '"},"req_id":' +
    IntToStr(aReqId) + '}';
end;

function sgcTraderKrakenTokenDue(aMintedMs, aNowMs: Int64): Boolean;
begin
  Result := (aMintedMs <= 0) or
    (aNowMs - aMintedMs >= CS_SGCTRADER_KRAKEN_TOKEN_REFRESH_MS);
end;

end.
