{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_KrakenFutures_Parse;

{$I sgcVer.inc}
{ Kraken Futures (derivatives) parse and normalize functions, public half
  (the public REST v3 and charts endpoints). No network, no VCL.

  Sources, fetched 2026-11-26:
  - REST: https://docs.kraken.com/api-reference/instrument-details/get-instruments,
  https://docs.kraken.com/api-reference/market-data/get-tickers,
  https://docs.kraken.com/api-reference/candles/market-candles
  - Unified WebSocket: https://docs.kraken.com/exchange/api-reference/unified-websocket
  and the unified-ws book, trade, ticker and ohlc pages. The unified socket
  speaks the Spot WS v2 format, so its market data messages are read with
  the functions of sgcTrader_Kraken_Parse (one TsgcTraderKrakenMarket per
  instrument: Symbol is the venue symbol PF_XBTUSD that the messages carry,
  AltName is the unified symbol BTC/USD:USD).

  Scope (owner decision for v1.1): linear multi collateral perpetuals only,
  symbol PF_ with type flexible_futures. Dated flexible futures (FF_),
  inverse (PI_, FI_), vanilla futures and options are skipped and counted.

  Grid. tickSize is the price step (not always a power of ten);
  contractValueTradePrecision p gives the size step 10^-p (p may be
  negative: steps of 10, 100, 1000). The REST answer has no minimum size,
  the size step is used. The checksum precisions are the decimals of
  tickSize and max(p, 0).

  Fees. The fee schedule endpoints are deprecated (2026-06-22) and the fees
  of an account come from a private endpoint: the instruments carry the
  public base tier, maker 0.02% and taker 0.05%, marked as defaults.

  Funding. /tickers gives relativeFundingRate (the rate as a fraction),
  markPrice and indexPrice; the perpetuals fund every hour, so the next
  funding time is the next full hour of the server time. }

interface

uses
  System.SysUtils, System.Classes,
  // sgc
  sgcTrader_Decimal, sgcTrader_Types, sgcTrader_Candles,
  sgcTrader_Kraken_Parse;

const
  CS_SGCTRADER_KRAKENF_PERP_PREFIX = 'PF_';
  CS_SGCTRADER_KRAKENF_PERP_TYPE = 'flexible_futures';
  { charts: at most 2000 candles per answer (live check 2026-11-26) }
  CS_SGCTRADER_KRAKENF_CANDLES_MAX = 2000;
  CS_SGCTRADER_KRAKENF_FUNDING_PERIOD_MS = 3600000;
  CS_SGCTRADER_KRAKENF_MAKER_FEE = '0.0002';
  CS_SGCTRADER_KRAKENF_TAKER_FEE = '0.0005';

  { BASE/QUOTE:QUOTE, the unified symbol of a linear perpetual }
function sgcTraderKrakenFuturesSymbol(const aBase, aQuote: string): string;
{ size step 10^-aPrecision }
function sgcTraderKrakenFuturesLotStep(aPrecision: Integer): TsgcTraderDecimal;
{ decimals of an exact decimal text ("0.01" is 2, "1" is 0) }
function sgcTraderKrakenFuturesDecimals(const aText: string): Integer;
{ charts resolution of an interval the unified ohlc channel also has, ''
  when there is none }
function sgcTraderKrakenFuturesResolution
  (aInterval: TsgcTraderInterval): string;
{ the next funding time after aServerMs (full hours), 0 when unknown }
function sgcTraderKrakenFuturesNextFunding(aServerMs: Int64): Int64;
{ REST /instruments: the PF_ perpetuals; aServerMs: serverTime, 0 when
  absent; raises EsgcTraderKrakenVenue on an error answer }
function sgcTraderKrakenFuturesParseInstruments(const aBody, aBrokerId: string;
  out aServerMs: Int64): TsgcTraderKrakenPairs;
{ REST /tickers: funding, mark and index of the PF_ perpetuals, Symbol is
  the venue symbol; raises EsgcTraderKrakenVenue }
function sgcTraderKrakenFuturesParseTickers(const aBody: string;
  out aServerMs: Int64): TArray<TsgcTraderFunding>;
{ charts candles, oldest first, every bar Closed; aMore: more_candles }
function sgcTraderKrakenFuturesParseCandles(const aBody: string;
  out aMore: Boolean): TArray<TsgcTraderCandle>;

{ --- private half (unified WebSocket, derivatives) ---
  Sources: https://docs.kraken.com/exchange/api-reference/unified-ws/executions
  and the positions, margin, balances, add_order pages of the same tree,
  https://docs.kraken.com/exchange/guides/general/clordid
  Client order ids. A derivatives cl_ord_id must be a UUIDv4. An sgcTrader id
  (1 to 20 characters of 0-9, a-z, A-Z and _) is packed into the free bits of
  a UUIDv4: 6 bits per character (code 1 to 63, code 0 pads), the version
  nibble 4 and the variant nibble 8, so the venue id maps back to the
  sgcTrader id without a table, also after a restart. }
type
  TsgcTraderKrakenFuturesPrivateKind = (kfpNone, kfpExecutions, kfpPositions,
    kfpMargin, kfpBalances, kfpAnswer, kfpOther);

  { positions channel; Symbol of each item is the venue symbol (tradeable) }
  TsgcTraderKrakenFuturesPositions = record
    IsSnapshot: Boolean;
    Error: string;
    Items: TArray<TsgcTraderPosition>;
    { options and futures that are not PF_ }
    Skipped: Integer;
  end;

const
  CS_SGCTRADER_KRAKENF_CLIENT_ID_MAX = 20;

  { '' when the id is empty, longer than 20 or has another character }
function sgcTraderKrakenFuturesClientIdToVenue(const aClientOrderId
  : string): string;
{ '' when aClOrdId (long or short form) is not such a UUID }
function sgcTraderKrakenFuturesClientIdFromVenue(const aClOrdId
  : string): string;
function sgcTraderKrakenFuturesPrivateKind(const aRaw: string)
  : TsgcTraderKrakenFuturesPrivateKind;
{ positions (with_margin): a message without type is the full list; a
  missing mark price stays zero }
function sgcTraderKrakenFuturesParsePositions(const aRaw: string;
  out aPositions: TsgcTraderKrakenFuturesPositions): Boolean;
{ margin of the flex (multi collateral) account as the USD row: Free is
  available_margin, Locked initial_margin; False for single collateral }
function sgcTraderKrakenFuturesParseMargin(const aRaw: string;
  out aBalance: TsgcTraderBalance): Boolean;
{ balances: the derivatives_multi_collateral wallet of each asset; USD is
  left to the margin row, other wallets (spot, earn, holding) are skipped }
function sgcTraderKrakenFuturesParseBalances(const aRaw: string;
  out aBalances: TArray<TsgcTraderBalance>; out aIsSnapshot: Boolean): Boolean;
{ reduce_only of every object item of an executions message, in the order
  of sgcTraderKrakenParseExecutions }
function sgcTraderKrakenFuturesParseReduceOnly(const aRaw: string)
  : TArray<Boolean>;
{ subscribe or unsubscribe frame of a private channel (executions with
  snap_orders and snap_trades, positions with_margin, margin, balances
  with snapshot); balances is account wide and takes no asset_class }
function sgcTraderKrakenFuturesPrivateSubscribe(const aMethod, aChannel,
  aToken: string; aReqId: Integer): string;

implementation

uses
  System.JSON, System.StrUtils, System.Generics.Collections;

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

function DoNumText(aObject: TJSONObject; const aName: string): string;
var
  vText: string;
begin
  Result := DoText(aObject, aName);
  if (Result <> '') and sgcTraderKrakenNumberText(Result, vText) then
    Result := vText;
end;

function DoFloat(aObject: TJSONObject; const aName: string): Double;
var
  vValue: TJSONValue;
begin
  Result := 0;
  vValue := aObject.GetValue(aName);
  if vValue is TJSONNumber then
    Result := TJSONNumber(vValue).AsDouble;
end;

function DoRoot(const aBody, aWhat: string): TJSONObject;
var
  vValue: TJSONValue;
  vError: string;
begin
  vValue := TJSONObject.ParseJSONValue(aBody);
  if not(vValue is TJSONObject) then
  begin
    vValue.Free;
    raise EsgcTraderKrakenVenue.Create('Kraken Futures ' + aWhat +
      ': not a JSON object');
  end;
  Result := TJSONObject(vValue);
  if DoText(Result, 'result') = 'error' then
  begin
    vError := DoText(Result, 'error');
    if vError = '' then
      vError := 'error';
    Result.Free;
    raise EsgcTraderKrakenVenue.Create('Kraken Futures ' + aWhat + ': '
      + vError);
  end;
end;

function DoArray(aRoot: TJSONObject; const aName, aWhat: string): TJSONArray;
var
  vValue: TJSONValue;
begin
  vValue := aRoot.GetValue(aName);
  if not(vValue is TJSONArray) then
    raise EsgcTraderKrakenVenue.Create('Kraken Futures ' + aWhat + ': no ' +
      aName + ' array');
  Result := TJSONArray(vValue);
end;

function sgcTraderKrakenFuturesSymbol(const aBase, aQuote: string): string;
begin
  Result := aBase + '/' + aQuote + ':' + aQuote;
end;

function sgcTraderKrakenFuturesLotStep(aPrecision: Integer): TsgcTraderDecimal;
var
  vMantissa: Int64;
  i: Integer;
begin
  if aPrecision >= 0 then
    Result := TsgcTraderDecimal.Create(1, aPrecision)
  else
  begin
    vMantissa := 1;
    for i := 1 to -aPrecision do
      vMantissa := vMantissa * 10;
    Result := TsgcTraderDecimal.Create(vMantissa, 0);
  end;
end;

function sgcTraderKrakenFuturesDecimals(const aText: string): Integer;
var
  vPos: Integer;
begin
  vPos := Pos('.', aText);
  if vPos = 0 then
    Result := 0
  else
    Result := Length(aText) - vPos;
end;

function sgcTraderKrakenFuturesResolution
  (aInterval: TsgcTraderInterval): string;
begin
  case sgcTraderKrakenIntervalMinutes(aInterval) of
    1:
      Result := '1m';
    5:
      Result := '5m';
    15:
      Result := '15m';
    30:
      Result := '30m';
    60:
      Result := '1h';
    240:
      Result := '4h';
    1440:
      Result := '1d';
    10080:
      Result := '1w';
  else
    Result := '';
  end;
end;

function sgcTraderKrakenFuturesNextFunding(aServerMs: Int64): Int64;
begin
  if aServerMs <= 0 then
    Result := 0
  else
    Result := (aServerMs div CS_SGCTRADER_KRAKENF_FUNDING_PERIOD_MS + 1) *
      CS_SGCTRADER_KRAKENF_FUNDING_PERIOD_MS;
end;

function DoFirstInitialMargin(aItem: TJSONObject; const aName: string): Double;
var
  vValue: TJSONValue;
begin
  Result := 0;
  vValue := aItem.GetValue(aName);
  if (vValue is TJSONArray) and (TJSONArray(vValue).Count > 0) and
    (TJSONArray(vValue).Items[0] is TJSONObject) then
    Result := DoFloat(TJSONObject(TJSONArray(vValue).Items[0]),
      'initialMargin');
end;

function DoInstrument(aItem: TJSONObject; const aBrokerId: string;
  out aPair: TsgcTraderKrakenPair): Boolean;
var
  vNative, vBase, vQuote, vTick: string;
  vPrecision: Integer;
  vSymbol: TsgcTraderSymbol;
  vInstrument: TsgcTraderInstrument;
  vMargin: Double;
begin
  Result := False;
  aPair := Default (TsgcTraderKrakenPair);
  vNative := DoText(aItem, 'symbol');
  if not StartsStr(CS_SGCTRADER_KRAKENF_PERP_PREFIX, vNative) or
    (DoText(aItem, 'type') <> CS_SGCTRADER_KRAKENF_PERP_TYPE) or
    SameText(DoText(aItem, 'isExpired'), 'true') then
    Exit;
  // ... REST sends BTC, the unified instrument channel XBT
  vBase := sgcTraderKrakenAssetName(UpperCase(DoText(aItem, 'base')));
  vQuote := UpperCase(DoText(aItem, 'quote'));
  if (vBase = '') or (vQuote = '') or not TsgcTraderSymbol.TryParse
    (sgcTraderKrakenFuturesSymbol(vBase, vQuote), vSymbol) then
    Exit;
  vInstrument := Default (TsgcTraderInstrument);
  vInstrument.BrokerId := aBrokerId;
  vInstrument.Symbol := vSymbol;
  vInstrument.NativeSymbol := vNative;
  vInstrument.Kind := tmkLinearPerp;
  vTick := DoNumText(aItem, 'tickSize');
  if not TsgcTraderDecimal.TryParse(vTick, vInstrument.PriceTick) or
    (vInstrument.PriceTick.Sign <= 0) then
    Exit;
  if not TryStrToInt(DoText(aItem, 'contractValueTradePrecision'), vPrecision)
  then
    Exit;
  vInstrument.LotStep := sgcTraderKrakenFuturesLotStep(vPrecision);
  vInstrument.MinQty := vInstrument.LotStep;
  if not TsgcTraderDecimal.TryParse(DoNumText(aItem, 'maxPositionSize'),
    vInstrument.MaxQty) then
    vInstrument.MaxQty := TsgcTraderDecimal.Zero;
  if not TsgcTraderDecimal.TryParse(DoNumText(aItem, 'contractSize'),
    vInstrument.ContractSize) or (vInstrument.ContractSize.Sign <= 0) then
    Exit;
  vInstrument.MinNotional := TsgcTraderDecimal.Zero;
  vMargin := DoFirstInitialMargin(aItem, 'retailMarginLevels');
  if vMargin <= 0 then
    vMargin := DoFirstInitialMargin(aItem, 'marginLevels');
  if vMargin > 0 then
    vInstrument.MaxLeverage := Round(1 / vMargin);
  if SameText(DoText(aItem, 'tradeable'), 'false') or
    SameText(DoText(aItem, 'suspended'), 'true') then
    vInstrument.Status := tisHalted
  else
    vInstrument.Status := tisTrading;
  sgcTraderSetFees(vInstrument,
    TsgcTraderDecimal.Parse(CS_SGCTRADER_KRAKENF_MAKER_FEE),
    TsgcTraderDecimal.Parse(CS_SGCTRADER_KRAKENF_TAKER_FEE), True);
  aPair.Instrument := vInstrument;
  aPair.AltName := vSymbol.ToString;
  aPair.PricePrecision := sgcTraderKrakenFuturesDecimals(vTick);
  if vPrecision > 0 then
    aPair.QtyPrecision := vPrecision
  else
    aPair.QtyPrecision := 0;
  Result := True;
end;

function sgcTraderKrakenFuturesParseInstruments(const aBody, aBrokerId: string;
  out aServerMs: Int64): TsgcTraderKrakenPairs;
var
  vRoot: TJSONObject;
  vList: TJSONArray;
  vPair: TsgcTraderKrakenPair;
  i: Integer;
begin
  Result.Pairs := nil;
  Result.Skipped := 0;
  vRoot := DoRoot(aBody, 'instruments');
  try
    if not sgcTraderKrakenParseTime(DoText(vRoot, 'serverTime'), aServerMs) then
      aServerMs := 0;
    vList := DoArray(vRoot, 'instruments', 'instruments');
    for i := 0 to vList.Count - 1 do
      if (vList.Items[i] is TJSONObject) and
        DoInstrument(TJSONObject(vList.Items[i]), aBrokerId, vPair) then
        Result.Pairs := Result.Pairs + [vPair]
      else
        Inc(Result.Skipped);
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKrakenFuturesParseTickers(const aBody: string;
  out aServerMs: Int64): TArray<TsgcTraderFunding>;
var
  vRoot, vItem: TJSONObject;
  vList: TJSONArray;
  vFunding: TsgcTraderFunding;
  i: Integer;
begin
  Result := nil;
  vRoot := DoRoot(aBody, 'tickers');
  try
    if not sgcTraderKrakenParseTime(DoText(vRoot, 'serverTime'), aServerMs) then
      aServerMs := 0;
    vList := DoArray(vRoot, 'tickers', 'tickers');
    for i := 0 to vList.Count - 1 do
    begin
      if not(vList.Items[i] is TJSONObject) then
        Continue;
      vItem := TJSONObject(vList.Items[i]);
      vFunding := Default (TsgcTraderFunding);
      vFunding.Symbol := DoText(vItem, 'symbol');
      if not StartsStr(CS_SGCTRADER_KRAKENF_PERP_PREFIX, vFunding.Symbol) or
        (vItem.GetValue('relativeFundingRate') = nil) then
        Continue;
      vFunding.Rate := DoFloat(vItem, 'relativeFundingRate');
      vFunding.MarkPrice := DoFloat(vItem, 'markPrice');
      vFunding.IndexPrice := DoFloat(vItem, 'indexPrice');
      vFunding.NextTime := sgcTraderKrakenFuturesNextFunding(aServerMs);
      Result := Result + [vFunding];
    end;
  finally
    vRoot.Free;
  end;
end;

function DoCandleValue(aItem: TJSONObject; const aName: string;
  out aValue: Double): Boolean;
var
  vDecimal: TsgcTraderDecimal;
begin
  Result := TsgcTraderDecimal.TryParse(DoNumText(aItem, aName), vDecimal);
  if Result then
    aValue := vDecimal.ToDouble
  else
    aValue := 0;
end;

function sgcTraderKrakenFuturesParseCandles(const aBody: string;
  out aMore: Boolean): TArray<TsgcTraderCandle>;
var
  vRoot, vItem: TJSONObject;
  vList: TJSONArray;
  vCandle: TsgcTraderCandle;
  i: Integer;
begin
  Result := nil;
  vRoot := DoRoot(aBody, 'candles');
  try
    aMore := SameText(DoText(vRoot, 'more_candles'), 'true');
    vList := DoArray(vRoot, 'candles', 'candles');
    for i := 0 to vList.Count - 1 do
    begin
      if not(vList.Items[i] is TJSONObject) then
        raise EsgcTraderKrakenVenue.Create
          ('Kraken Futures candles: malformed bar');
      vItem := TJSONObject(vList.Items[i]);
      vCandle := Default (TsgcTraderCandle);
      if not TryStrToInt64(DoText(vItem, 'time'), vCandle.OpenTime) or
        not DoCandleValue(vItem, 'open', vCandle.Open) or
        not DoCandleValue(vItem, 'high', vCandle.High) or
        not DoCandleValue(vItem, 'low', vCandle.Low) or
        not DoCandleValue(vItem, 'close', vCandle.Close) or
        not DoCandleValue(vItem, 'volume', vCandle.Volume) then
        raise EsgcTraderKrakenVenue.Create
          ('Kraken Futures candles: malformed bar');
      vCandle.Closed := True;
      Result := Result + [vCandle];
    end;
  finally
    vRoot.Free;
  end;
end;

{ --- private half --- }

const
  CS_KRAKENF_ID_CHARS =
    '0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_';
  CS_KRAKENF_HEX = '0123456789abcdef';
  CS_KRAKENF_FLEX_WALLET = 'derivatives_multi_collateral';

function sgcTraderKrakenFuturesClientIdToVenue(const aClientOrderId
  : string): string;
var
  vBits: array [0 .. 119] of Byte;
  vHex: string;
  vCode, vNibble, i, j, k: Integer;
begin
  Result := '';
  if (Length(aClientOrderId) < 1) or
    (Length(aClientOrderId) > CS_SGCTRADER_KRAKENF_CLIENT_ID_MAX) then
    Exit;
  FillChar(vBits, SizeOf(vBits), 0);
  for i := 1 to Length(aClientOrderId) do
  begin
    vCode := Pos(aClientOrderId[i], CS_KRAKENF_ID_CHARS);
    if vCode = 0 then
      Exit;
    for j := 0 to 5 do
      vBits[(i - 1) * 6 + j] := (vCode shr (5 - j)) and 1;
  end;
  vHex := '';
  k := 0;
  for i := 0 to 31 do
    if i = 12 then
      vHex := vHex + '4'
    else if i = 16 then
      vHex := vHex + '8'
    else
    begin
      vNibble := (vBits[k] shl 3) or (vBits[k + 1] shl 2) or
        (vBits[k + 2] shl 1) or vBits[k + 3];
      Inc(k, 4);
      vHex := vHex + CS_KRAKENF_HEX[vNibble + 1];
    end;
  Result := Copy(vHex, 1, 8) + '-' + Copy(vHex, 9, 4) + '-' + Copy(vHex, 13, 4)
    + '-' + Copy(vHex, 17, 4) + '-' + Copy(vHex, 21, 12);
end;

function sgcTraderKrakenFuturesClientIdFromVenue(const aClOrdId
  : string): string;
var
  vBits: array [0 .. 119] of Byte;
  vHex: string;
  vCode, vNibble, i, j, k: Integer;
  vEnd: Boolean;
begin
  Result := '';
  vHex := LowerCase(StringReplace(aClOrdId, '-', '', [rfReplaceAll]));
  if (Length(vHex) <> 32) or (vHex[13] <> '4') or (vHex[17] <> '8') then
    Exit;
  k := 0;
  for i := 0 to 31 do
  begin
    if (i = 12) or (i = 16) then
      Continue;
    vNibble := Pos(vHex[i + 1], CS_KRAKENF_HEX) - 1;
    if vNibble < 0 then
      Exit;
    for j := 0 to 3 do
      vBits[k + j] := (vNibble shr (3 - j)) and 1;
    Inc(k, 4);
  end;
  vEnd := False;
  for i := 0 to CS_SGCTRADER_KRAKENF_CLIENT_ID_MAX - 1 do
  begin
    vCode := 0;
    for j := 0 to 5 do
      vCode := (vCode shl 1) or vBits[i * 6 + j];
    if vCode = 0 then
      vEnd := True
    else if vEnd then
      Exit('')
    else
      Result := Result + CS_KRAKENF_ID_CHARS[vCode];
  end;
end;

function DoPrivateRoot(const aRaw: string): TJSONObject;
var
  vValue: TJSONValue;
begin
  Result := nil;
  vValue := TJSONObject.ParseJSONValue(aRaw);
  if vValue is TJSONObject then
    Result := TJSONObject(vValue)
  else
    vValue.Free;
end;

function DoDecOf(aObject: TJSONObject; const aName: string): TsgcTraderDecimal;
begin
  if not TsgcTraderDecimal.TryParse(DoNumText(aObject, aName), Result) then
    Result := TsgcTraderDecimal.Zero;
end;

function sgcTraderKrakenFuturesPrivateKind(const aRaw: string)
  : TsgcTraderKrakenFuturesPrivateKind;
var
  vRoot: TJSONObject;
  vChannel: string;
begin
  Result := kfpNone;
  vRoot := DoPrivateRoot(aRaw);
  if vRoot = nil then
    Exit;
  try
    vChannel := DoText(vRoot, 'channel');
    if vChannel = 'executions' then
      Result := kfpExecutions
    else if vChannel = 'positions' then
      Result := kfpPositions
    else if vChannel = 'margin' then
      Result := kfpMargin
    else if vChannel = 'balances' then
      Result := kfpBalances
    else if (vChannel = '') and (DoText(vRoot, 'method') <> '') then
      Result := kfpAnswer
    else
      Result := kfpOther;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKrakenFuturesParsePositions(const aRaw: string;
  out aPositions: TsgcTraderKrakenFuturesPositions): Boolean;
var
  vRoot, vData, vItem: TJSONObject;
  vValue: TJSONValue;
  vPos: TsgcTraderPosition;
  vSymbol: string;
  vMs: Int64;
  i: Integer;
begin
  aPositions := Default (TsgcTraderKrakenFuturesPositions);
  Result := False;
  vRoot := DoPrivateRoot(aRaw);
  if vRoot = nil then
    Exit;
  try
    if DoText(vRoot, 'channel') <> 'positions' then
      Exit;
    // ... the first message of a subscription is the full list; the
    // ... with_margin doc example carries no type
    aPositions.IsSnapshot := DoText(vRoot, 'type') <> 'update';
    aPositions.Error := DoText(vRoot, 'error');
    vValue := vRoot.GetValue('data');
    if not(vValue is TJSONObject) then
      Exit(aPositions.Error <> '');
    vData := TJSONObject(vValue);
    if not sgcTraderKrakenParseTime(DoText(vData, 'time'), vMs) then
      vMs := 0;
    vValue := vData.GetValue('options');
    if vValue is TJSONArray then
      Inc(aPositions.Skipped, TJSONArray(vValue).Count);
    vValue := vData.GetValue('futures');
    if vValue is TJSONArray then
      for i := 0 to TJSONArray(vValue).Count - 1 do
      begin
        if not(TJSONArray(vValue).Items[i] is TJSONObject) then
          Continue;
        vItem := TJSONObject(TJSONArray(vValue).Items[i]);
        vSymbol := DoText(vItem, 'tradeable');
        if not StartsStr(CS_SGCTRADER_KRAKENF_PERP_PREFIX, vSymbol) then
        begin
          Inc(aPositions.Skipped);
          Continue;
        end;
        vPos := Default (TsgcTraderPosition);
        vPos.Symbol := vSymbol;
        vPos.Qty := DoDecOf(vItem, 'size');
        vPos.EntryPrice := DoDecOf(vItem, 'entry_price');
        vPos.MarkPrice := DoDecOf(vItem, 'mark_price');
        vPos.LiquidationPrice := DoDecOf(vItem, 'liquidation_threshold');
        vPos.UnrealizedPnL := DoFloat(vItem, 'pnl');
        vPos.Margin := DoFloat(vItem, 'initial_margin');
        // ... an isolated position reports its fixed leverage, a cross one
        // ... the cross maximum
        if vItem.GetValue('max_fixed_leverage') is TJSONNumber then
        begin
          vPos.MarginMode := tmmIsolated;
          vPos.Leverage := Round(DoFloat(vItem, 'max_fixed_leverage'));
        end
        else
        begin
          vPos.MarginMode := tmmCross;
          vPos.Leverage := Round(DoFloat(vItem, 'cross_max_leverage'));
        end;
        vPos.UpdateTime := vMs;
        aPositions.Items := aPositions.Items + [vPos];
      end;
    Result := True;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKrakenFuturesParseMargin(const aRaw: string;
  out aBalance: TsgcTraderBalance): Boolean;
var
  vRoot: TJSONObject;
  vValue: TJSONValue;
begin
  aBalance := Default (TsgcTraderBalance);
  Result := False;
  vRoot := DoPrivateRoot(aRaw);
  if vRoot = nil then
    Exit;
  try
    // ... single collateral wallets margin the inverse contracts (not v1)
    if (DoText(vRoot, 'channel') <> 'margin') or
      (DoText(vRoot, 'type') <> 'multi_collateral') then
      Exit;
    vValue := vRoot.GetValue('data');
    if not(vValue is TJSONObject) then
      Exit;
    aBalance.Asset := 'USD';
    aBalance.Free := DoDecOf(TJSONObject(vValue), 'available_margin');
    aBalance.Locked := DoDecOf(TJSONObject(vValue), 'initial_margin');
    Result := True;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKrakenFuturesParseBalances(const aRaw: string;
  out aBalances: TArray<TsgcTraderBalance>; out aIsSnapshot: Boolean): Boolean;
var
  vRoot, vItem, vWallet: TJSONObject;
  vData, vWallets: TJSONValue;
  vBalance: TsgcTraderBalance;
  vAsset: string;
  i, j: Integer;
begin
  aBalances := nil;
  aIsSnapshot := False;
  Result := False;
  vRoot := DoPrivateRoot(aRaw);
  if vRoot = nil then
    Exit;
  try
    if DoText(vRoot, 'channel') <> 'balances' then
      Exit;
    aIsSnapshot := DoText(vRoot, 'type') = 'snapshot';
    vData := vRoot.GetValue('data');
    if not(vData is TJSONArray) then
      Exit;
    for i := 0 to TJSONArray(vData).Count - 1 do
    begin
      if not(TJSONArray(vData).Items[i] is TJSONObject) then
        Continue;
      vItem := TJSONObject(TJSONArray(vData).Items[i]);
      vAsset := DoText(vItem, 'asset');
      if (vAsset = '') or (vAsset = 'USD') then
        Continue;
      vBalance := Default (TsgcTraderBalance);
      vBalance.Asset := vAsset;
      vBalance.Locked := TsgcTraderDecimal.Zero;
      if aIsSnapshot then
      begin
        vWallets := vItem.GetValue('wallets');
        if not(vWallets is TJSONArray) then
          Continue;
        vWallet := nil;
        for j := 0 to TJSONArray(vWallets).Count - 1 do
          if (TJSONArray(vWallets).Items[j] is TJSONObject) and
            (DoText(TJSONObject(TJSONArray(vWallets).Items[j]), 'type')
            = CS_KRAKENF_FLEX_WALLET) then
            vWallet := TJSONObject(TJSONArray(vWallets).Items[j]);
        if vWallet = nil then
          Continue;
        vBalance.Free := DoDecOf(vWallet, 'balance');
      end
      else
      begin
        // ... an update is one ledger entry with the balance after it
        if DoText(vItem, 'wallet_type') <> CS_KRAKENF_FLEX_WALLET then
          Continue;
        vBalance.Free := DoDecOf(vItem, 'balance');
      end;
      aBalances := aBalances + [vBalance];
    end;
    Result := True;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKrakenFuturesParseReduceOnly(const aRaw: string)
  : TArray<Boolean>;
var
  vRoot: TJSONObject;
  vData: TJSONValue;
  i: Integer;
begin
  Result := nil;
  vRoot := DoPrivateRoot(aRaw);
  if vRoot = nil then
    Exit;
  try
    vData := vRoot.GetValue('data');
    if vData is TJSONArray then
      for i := 0 to TJSONArray(vData).Count - 1 do
        if TJSONArray(vData).Items[i] is TJSONObject then
          Result := Result + [DoText(TJSONObject(TJSONArray(vData).Items[i]),
            'reduce_only') = 'true'];
  finally
    vRoot.Free;
  end;
end;

function sgcTraderKrakenFuturesPrivateSubscribe(const aMethod, aChannel,
  aToken: string; aReqId: Integer): string;
begin
  Result := '{"method":"' + aMethod + '","params":{"channel":"' +
    aChannel + '",';
  if aChannel <> 'balances' then
    Result := Result + '"asset_class":"derivatives",';
  if aMethod = 'subscribe' then
  begin
    if aChannel = 'executions' then
      Result := Result + '"snap_orders":true,"snap_trades":true,'
    else if aChannel = 'positions' then
      Result := Result + '"with_margin":true,'
    else if aChannel = 'balances' then
      Result := Result + '"snapshot":true,';
  end;
  Result := Result + '"token":"' + aToken + '"},"req_id":' +
    IntToStr(aReqId) + '}';
end;

end.
