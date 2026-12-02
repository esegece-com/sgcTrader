{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_Watchlist_Logic;

{$I sgcVer.inc}
{ the logic of the watchlist, without VCL: the rows and their JSON file, the
  compact volume text, the 24h change, the sparkline points and the symbol
  candidates of the add box (the hub has no instrument list: a typed text is
  turned into unified symbols that TryGetInstrument checks). }

interface

uses
  System.SysUtils, System.Math, System.Generics.Collections, System.JSON,
  // sgc
  sgcTrader_Types;

const
  CS_TRADER_WATCH_FILE = 'watchlist.json';
  CS_TRADER_WATCH_SPARK_POINTS = 24;
  CS_TRADER_WATCH_DAY_MS = 86400000;
  CS_TRADER_WATCH_DEFAULT: array [0 .. 4] of string = ('BTC/USDT', 'ETH/USDT',
    'SOL/USDT', 'BNB/USDT', 'XRP/USDT');
  { the USDT linear perpetuals of a broker without spot markets (USD-M) }
  CS_TRADER_WATCH_DEFAULT_PERP: array [0 .. 4] of string = ('BTC/USDT:USDT',
    'ETH/USDT:USDT', 'SOL/USDT:USDT', 'BNB/USDT:USDT', 'XRP/USDT:USDT');

type
  TsgcTraderWatchItem = record
    BrokerKey: string;
    Symbol: string;
  end;

  TsgcTraderWatchItems = TArray<TsgcTraderWatchItem>;

  { True when the broker of a key has spot markets }
  TsgcTraderWatchHasSpot = reference to function(const aBrokerKey
    : string): Boolean;
  { the instrument symbols of the broker of a key, empty until loaded }
  TsgcTraderWatchKnown = reference to function(const aBrokerKey: string)
    : TArray<string>;

var
  { set by the main window (UI thread only): whether the broker of a key has
    spot markets, for sgcTraderWatchDefault; nil gives the spot pairs }
  sgcTraderWatchHasSpot: TsgcTraderWatchHasSpot;
  { set by the main window (UI thread only): the symbols the venue of a key
    lists, so the default rows are symbols it holds; nil or an empty list
    gives the static defaults }
  sgcTraderWatchKnown: TsgcTraderWatchKnown;

  { the default symbols of a broker: the USDT spot pairs when it has spot
    markets, else the USDT linear perpetuals (BTC/USDT:USDT ...), so a broker
    without spot never starts on symbols it does not know }
function sgcTraderDefaultSymbols(aHasSpot: Boolean): TArray<string>;
{ the first default symbol: BTC/USDT, or BTC/USDT:USDT without spot }
function sgcTraderDefaultSymbol(aHasSpot: Boolean): string;
{ the default symbols a venue holds: sgcTraderDefaultSymbols when aKnown is
  empty (not loaded yet); else for each default base the default when the
  venue lists it, else the same base quoted (and settled, for a perp) in USD
  or USDC when it lists that. A base without one is left out; with none
  left, the first symbol of aKnown }
function sgcTraderVenueDefaults(aHasSpot: Boolean; const aKnown: TArray<string>)
  : TArray<string>;
{ the symbol of the default link once the instruments of the venue are
  known: aSymbol when aKnown is empty, when the venue lists it or when it is
  no default symbol (the user chose it); else the first of
  sgcTraderVenueDefaults }
function sgcTraderVenueSymbol(const aSymbol: string; aHasSpot: Boolean;
  const aKnown: TArray<string>): string;
{ the default rows of a broker key: sgcTraderDefaultSymbols of what
  sgcTraderWatchHasSpot reports for the key }
function sgcTraderWatchDefault(const aBrokerKey: string): TsgcTraderWatchItems;
{ True when aItem is a default row of aBrokerKey: a row of that broker with
  one of the default spot pairs or USDT perps }
function sgcTraderWatchIsDefaultRow(const aItem: TsgcTraderWatchItem;
  const aBrokerKey: string): Boolean;
{ the rows after the default source moved from aOldKey to aNewKey: the
  default rows of aNewKey, then the rows of aItems that are not default rows
  of aOldKey (the rows the user added), each row once; a copy of aItems when
  both keys are the same or aNewKey is empty }
function sgcTraderWatchFollow(const aItems: TsgcTraderWatchItems;
  const aOldKey, aNewKey: string): TsgcTraderWatchItems;
{ True once the venue of aKey lists its instruments and a default row of aKey
  in aItems is a symbol it does not list: aResult has the default rows the
  venue holds, then the other rows of aItems, each once. False (aResult a
  copy of aItems) before the instruments are known or when the venue lists
  every default row }
function sgcTraderWatchVenueRows(const aItems: TsgcTraderWatchItems;
  const aKey: string; out aResult: TsgcTraderWatchItems): Boolean;
function sgcTraderWatchIndexOf(const aItems: TsgcTraderWatchItems;
  const aBrokerKey, aSymbol: string): Integer;
function sgcTraderWatchToJSON(const aItems: TsgcTraderWatchItems)
  : string; overload;
{ with aSource, the broker key the default rows were made for ('' leaves it
  out) }
function sgcTraderWatchToJSON(const aItems: TsgcTraderWatchItems;
  const aSource: string): string; overload;
{ False for a text that is not a watchlist; rows without a broker or a
  symbol and repeated rows are left out }
function sgcTraderWatchFromJSON(const aText: string;
  out aItems: TsgcTraderWatchItems): Boolean; overload;
{ with the source of the default rows, '' for a file written without one }
function sgcTraderWatchFromJSON(const aText: string;
  out aItems: TsgcTraderWatchItems; out aSource: string): Boolean; overload;
{ 1.2K, 12.3M, 123B; one decimal below 100 of the unit, none from 100 }
function sgcTraderCompactVolume(aValue: Double): string;
{ the change in percent from aOpen to aLast; False when aOpen is not > 0 }
function sgcTraderChangePct(aLast, aOpen: Double; out aPct: Double): Boolean;
{ +1.23%, -0.45%, 0.00% }
function sgcTraderChangePctText(aPct: Double): string;
{ at most aMaxPoints values sampled evenly, the first and the last kept }
function sgcTraderReducePoints(const aValues: TArray<Double>;
  aMaxPoints: Integer): TArray<Double>;
{ the closes of the candles (oldest first) opened in the last aSpanMs before
  aNowMs (aNowMs <= 0: every candle), reduced to aMaxPoints }
function sgcTraderSparkPoints(const aCandles: TArray<TsgcTraderCandle>;
  aNowMs, aSpanMs: Int64; aMaxPoints: Integer): TArray<Double>;
{ the unified symbols a typed text can mean, most likely first: 'sol' gives
  SOL/USDT and SOL/USDT:USDT, 'ethbtc' gives ETH/BTC and ETH/BTC:BTC }
function sgcTraderSymbolCandidates(const aText: string): TArray<string>;
{ the text of the symbol cell: a USDT spot pair shows its base (BTC),
  any other spot pair its symbol (ETH/BTC). A perpetual BASE/QUOTE:SETTLE
  shows PERP: settled in USDT as its quote, BASE PERP (BTC PERP); settled
  in its quote, BASE/QUOTE PERP; else with the settle asset,
  BASE/QUOTE:SETTLE PERP. A dated future and a malformed symbol stay as
  they are. The keys, the order and the hint keep the unified symbol }
function sgcTraderWatchSymbolText(const aSymbol: string): string;

const
  { the columns of the watchlist, the indexes of TsgcTraderWatchWidths }
  CS_TRADER_WATCH_COL_SYMBOL = 0;
  CS_TRADER_WATCH_COL_LAST = 1;
  CS_TRADER_WATCH_COL_CHANGE = 2;
  CS_TRADER_WATCH_COL_VOLUME = 3;
  CS_TRADER_WATCH_COL_SPARK = 4;

type
  { a width in DIPs per watchlist column (CS_TRADER_WATCH_COL_*) }
  TsgcTraderWatchWidths = array [0 .. 4] of Integer;

  { the column widths in aAvail DIPs. aNeed is the width each column needs:
    the grid measure of its header and cells with the padding, for the
    sparkline its smallest width. Symbol, last, change and the sparkline get
    their need; the volume only when the room left holds its need, else 0
    (hidden). The room left is shared evenly by the shown columns and the
    sparkline takes the rounding, so the widths add up to aAvail. When the
    four do not fit they shrink in proportion. aAvail <= 0 gives aNeed. }
function sgcTraderWatchColumnWidths(aAvail: Integer;
  const aNeed: TsgcTraderWatchWidths): TsgcTraderWatchWidths;

const
  { the watchlist reads the tickers of the rows in view at most 8 times per
    second and the sparkline candles once per second }
  CS_TRADER_WATCH_TICKER_MS = 125;
  CS_TRADER_WATCH_CANDLE_MS = 1000;
  { the strongest flash blend of a changed last price }
  CS_TRADER_WATCH_FLASH_ALPHA = 0.45;
  { the bits of sgcTraderWatchChangedCells }
  CS_TRADER_WATCH_CELL_LAST = 1;
  CS_TRADER_WATCH_CELL_CHANGE = 2;
  CS_TRADER_WATCH_CELL_VOLUME = 4;

type
  { the texts a watchlist row shows }
  TsgcTraderWatchCells = record
    Last: string;
    Change: string;
    Volume: string;
  end;

  { True when a tick is due at aNowMs; aNextMs moves on by aPeriodMs, a running
    deadline that starts again from aNowMs after a stall, so no burst follows }
function sgcTraderWatchGate(aNowMs: Int64; var aNextMs: Int64;
  aPeriodMs: Integer): Boolean;
{ the CS_TRADER_WATCH_CELL_* bits of the cells whose text changed }
function sgcTraderWatchChangedCells(const aOld,
  aNew: TsgcTraderWatchCells): Integer;
{ True when both point lists hold the same values, bit for bit }
function sgcTraderWatchSamePoints(const aOld, aNew: TArray<Double>): Boolean;
{ the flash blend of a price change aAgeMs old: it fades in aStepMs steps and
  is gone from the first step at or after aFlashMs }
function sgcTraderWatchFlashAmount(aAgeMs, aFlashMs, aStepMs: Int64): Double;

implementation

const
  CS_QUOTES: array [0 .. 9] of string = ('USDT', 'USDC', 'FDUSD', 'BTC', 'ETH',
    'BNB', 'EUR', 'TRY', 'BRL', 'DAI');
  // the quotes a default base is looked up in on a venue, first match wins
  CS_VENUE_QUOTES: array [0 .. 2] of string = ('USDT', 'USD', 'USDC');

function sgcTraderDefaultSymbols(aHasSpot: Boolean): TArray<string>;
var
  i: Integer;
begin
  SetLength(Result, Length(CS_TRADER_WATCH_DEFAULT));
  for i := 0 to High(CS_TRADER_WATCH_DEFAULT) do
    if aHasSpot then
      Result[i] := CS_TRADER_WATCH_DEFAULT[i]
    else
      Result[i] := CS_TRADER_WATCH_DEFAULT_PERP[i];
end;

function sgcTraderDefaultSymbol(aHasSpot: Boolean): string;
begin
  if aHasSpot then
    Result := CS_TRADER_WATCH_DEFAULT[0]
  else
    Result := CS_TRADER_WATCH_DEFAULT_PERP[0];
end;

function DoVenueKnown(const aKnown: TArray<string>)
  : TDictionary<string, Boolean>;
var
  i: Integer;
begin
  Result := TDictionary<string, Boolean>.Create;
  for i := 0 to High(aKnown) do
    Result.AddOrSetValue(UpperCase(aKnown[i]), True);
end;

function DoIsStaticDefault(const aSymbol: string): Boolean;
var
  i: Integer;
begin
  Result := False;
  for i := 0 to High(CS_TRADER_WATCH_DEFAULT) do
    if SameText(aSymbol, CS_TRADER_WATCH_DEFAULT[i]) or
      SameText(aSymbol, CS_TRADER_WATCH_DEFAULT_PERP[i]) then
      Exit(True);
end;

function sgcTraderVenueDefaults(aHasSpot: Boolean; const aKnown: TArray<string>)
  : TArray<string>;
var
  oKnown: TDictionary<string, Boolean>;
  vBase, vSymbol: string;
  i, j: Integer;
begin
  if Length(aKnown) = 0 then
    Exit(sgcTraderDefaultSymbols(aHasSpot));
  Result := nil;
  oKnown := DoVenueKnown(aKnown);
  try
    for i := 0 to High(CS_TRADER_WATCH_DEFAULT) do
    begin
      vBase := Copy(CS_TRADER_WATCH_DEFAULT[i], 1,
        Pos('/', CS_TRADER_WATCH_DEFAULT[i]) - 1);
      for j := 0 to High(CS_VENUE_QUOTES) do
      begin
        vSymbol := vBase + '/' + CS_VENUE_QUOTES[j];
        if not aHasSpot then
          vSymbol := vSymbol + ':' + CS_VENUE_QUOTES[j];
        if oKnown.ContainsKey(vSymbol) then
        begin
          Result := Result + [vSymbol];
          Break;
        end;
      end;
    end;
  finally
    oKnown.Free;
  end;
  if Result = nil then
    Result := [aKnown[0]];
end;

function sgcTraderVenueSymbol(const aSymbol: string; aHasSpot: Boolean;
  const aKnown: TArray<string>): string;
var
  oKnown: TDictionary<string, Boolean>;
  vListed: Boolean;
begin
  Result := aSymbol;
  if (Length(aKnown) = 0) or not DoIsStaticDefault(aSymbol) then
    Exit;
  oKnown := DoVenueKnown(aKnown);
  try
    vListed := oKnown.ContainsKey(UpperCase(aSymbol));
  finally
    oKnown.Free;
  end;
  if not vListed then
    Result := sgcTraderVenueDefaults(aHasSpot, aKnown)[0];
end;

function sgcTraderWatchDefault(const aBrokerKey: string): TsgcTraderWatchItems;
var
  vSymbols, vKnown: TArray<string>;
  i: Integer;
begin
  vKnown := nil;
  if Assigned(sgcTraderWatchKnown) then
    vKnown := sgcTraderWatchKnown(aBrokerKey);
  vSymbols := sgcTraderVenueDefaults(not Assigned(sgcTraderWatchHasSpot) or
    sgcTraderWatchHasSpot(aBrokerKey), vKnown);
  SetLength(Result, Length(vSymbols));
  for i := 0 to High(vSymbols) do
  begin
    Result[i].BrokerKey := aBrokerKey;
    Result[i].Symbol := vSymbols[i];
  end;
end;

function sgcTraderWatchIsDefaultRow(const aItem: TsgcTraderWatchItem;
  const aBrokerKey: string): Boolean;
begin
  Result := False;
  if (aBrokerKey = '') or not SameText(aItem.BrokerKey, aBrokerKey) then
    Exit;
  if DoIsStaticDefault(aItem.Symbol) then
    Exit(True);
  // a default the venue holds in place of a static one (BTC/USD:USD)
  Result := sgcTraderWatchIndexOf(sgcTraderWatchDefault(aBrokerKey), aBrokerKey,
    aItem.Symbol) >= 0;
end;

function sgcTraderWatchFollow(const aItems: TsgcTraderWatchItems;
  const aOldKey, aNewKey: string): TsgcTraderWatchItems;
var
  i: Integer;
begin
  if (aNewKey = '') or SameText(aOldKey, aNewKey) then
    Exit(Copy(aItems));
  Result := sgcTraderWatchDefault(aNewKey);
  for i := 0 to High(aItems) do
    if not sgcTraderWatchIsDefaultRow(aItems[i], aOldKey) and
      (sgcTraderWatchIndexOf(Result, aItems[i].BrokerKey, aItems[i].Symbol) < 0)
    then
      Result := Result + [aItems[i]];
end;

function sgcTraderWatchVenueRows(const aItems: TsgcTraderWatchItems;
  const aKey: string; out aResult: TsgcTraderWatchItems): Boolean;
var
  oKnown: TDictionary<string, Boolean>;
  vKnown: TArray<string>;
  i: Integer;
begin
  aResult := Copy(aItems);
  Result := False;
  vKnown := nil;
  if Assigned(sgcTraderWatchKnown) then
    vKnown := sgcTraderWatchKnown(aKey);
  if Length(vKnown) = 0 then
    Exit;
  oKnown := DoVenueKnown(vKnown);
  try
    for i := 0 to High(aItems) do
      if sgcTraderWatchIsDefaultRow(aItems[i], aKey) and
        not oKnown.ContainsKey(UpperCase(aItems[i].Symbol)) then
        Result := True;
  finally
    oKnown.Free;
  end;
  if not Result then
    Exit;
  aResult := sgcTraderWatchDefault(aKey);
  for i := 0 to High(aItems) do
    if not sgcTraderWatchIsDefaultRow(aItems[i], aKey) and
      (sgcTraderWatchIndexOf(aResult, aItems[i].BrokerKey, aItems[i].Symbol) < 0)
    then
      aResult := aResult + [aItems[i]];
end;

function sgcTraderWatchIndexOf(const aItems: TsgcTraderWatchItems;
  const aBrokerKey, aSymbol: string): Integer;
var
  i: Integer;
begin
  for i := 0 to High(aItems) do
    if SameText(aItems[i].BrokerKey, aBrokerKey) and
      SameText(aItems[i].Symbol, aSymbol) then
      Exit(i);
  Result := -1;
end;

function sgcTraderWatchToJSON(const aItems: TsgcTraderWatchItems): string;
begin
  Result := sgcTraderWatchToJSON(aItems, '');
end;

function sgcTraderWatchToJSON(const aItems: TsgcTraderWatchItems;
  const aSource: string): string;
var
  oRoot, oRow: TJSONObject;
  oRows: TJSONArray;
  i: Integer;
begin
  oRoot := TJSONObject.Create;
  try
    if aSource <> '' then
      oRoot.AddPair('source', aSource);
    oRows := TJSONArray.Create;
    oRoot.AddPair('rows', oRows);
    for i := 0 to High(aItems) do
    begin
      oRow := TJSONObject.Create;
      oRow.AddPair('broker', aItems[i].BrokerKey);
      oRow.AddPair('symbol', aItems[i].Symbol);
      oRows.AddElement(oRow);
    end;
    Result := oRoot.ToJSON;
  finally
    oRoot.Free;
  end;
end;

function sgcTraderWatchFromJSON(const aText: string;
  out aItems: TsgcTraderWatchItems): Boolean;
var
  vSource: string;
begin
  Result := sgcTraderWatchFromJSON(aText, aItems, vSource);
end;

function sgcTraderWatchFromJSON(const aText: string;
  out aItems: TsgcTraderWatchItems; out aSource: string): Boolean;
var
  oValue: TJSONValue;
  oRows: TJSONArray;
  i: Integer;
  vItem: TsgcTraderWatchItem;
begin
  aItems := nil;
  aSource := '';
  Result := False;
  oValue := TJSONObject.ParseJSONValue(aText);
  try
    if not(oValue is TJSONObject) then
      Exit;
    aSource := Trim(TJSONObject(oValue).GetValue<string>('source', ''));
    if not TJSONObject(oValue).TryGetValue<TJSONArray>('rows', oRows) then
      Exit;
    for i := 0 to oRows.Count - 1 do
    begin
      if not(oRows.Items[i] is TJSONObject) then
        Continue;
      vItem.BrokerKey := Trim(TJSONObject(oRows.Items[i])
        .GetValue<string>('broker', ''));
      vItem.Symbol := Trim(TJSONObject(oRows.Items[i])
        .GetValue<string>('symbol', ''));
      if (vItem.BrokerKey = '') or (vItem.Symbol = '') or
        (sgcTraderWatchIndexOf(aItems, vItem.BrokerKey, vItem.Symbol) >= 0) then
        Continue;
      aItems := aItems + [vItem];
    end;
    Result := True;
  finally
    oValue.Free;
  end;
end;

function sgcTraderCompactVolume(aValue: Double): string;
const
  CS_UNITS: array [0 .. 4] of string = ('', 'K', 'M', 'B', 'T');
var
  vValue, vRounded: Double;
  vUnit: Integer;
  vDecimals: Boolean;
  vSign: string;
begin
  if IsNan(aValue) or IsInfinite(aValue) then
    Exit('');
  vSign := '';
  if aValue < 0 then
    vSign := '-';
  vValue := Abs(aValue);
  vUnit := 0;
  while (vUnit < High(CS_UNITS)) and (vValue >= 1000) do
  begin
    vValue := vValue / 1000;
    Inc(vUnit);
  end;
  vRounded := Trunc(vValue * 10 + 0.5) / 10;
  vDecimals := vRounded < 100;
  if not vDecimals then
    vRounded := Trunc(vValue + 0.5);
  // 999.96K is 1.0M, not 1000K
  if (vRounded >= 1000) and (vUnit < High(CS_UNITS)) then
  begin
    Inc(vUnit);
    vRounded := vRounded / 1000;
    vDecimals := True;
  end;
  if vUnit = 0 then
  begin
    if vDecimals then
      Result := FormatFloat('0.#', vRounded, TFormatSettings.Invariant)
    else
      Result := FormatFloat('0', vRounded, TFormatSettings.Invariant);
  end
  else if vDecimals then
    Result := FormatFloat('0.0', vRounded, TFormatSettings.Invariant)
  else
    Result := FormatFloat('0', vRounded, TFormatSettings.Invariant);
  if Result = '0' then
    vSign := '';
  Result := vSign + Result + CS_UNITS[vUnit];
end;

function sgcTraderChangePct(aLast, aOpen: Double; out aPct: Double): Boolean;
begin
  Result := (aOpen > 0) and not IsNan(aLast);
  if Result then
    aPct := (aLast - aOpen) / aOpen * 100
  else
    aPct := 0;
end;

function sgcTraderChangePctText(aPct: Double): string;
var
  vHundredths: Int64;
begin
  if IsNan(aPct) or IsInfinite(aPct) then
    Exit('');
  vHundredths := Trunc(Abs(aPct) * 100 + 0.5);
  Result := FormatFloat('0.00', vHundredths / 100,
    TFormatSettings.Invariant) + '%';
  if vHundredths = 0 then
    Exit;
  if aPct > 0 then
    Result := '+' + Result
  else
    Result := '-' + Result;
end;

function sgcTraderReducePoints(const aValues: TArray<Double>;
  aMaxPoints: Integer): TArray<Double>;
var
  i, n: Integer;
begin
  n := Length(aValues);
  if (aMaxPoints <= 0) or (n = 0) then
    Exit(nil);
  if n <= aMaxPoints then
    Exit(Copy(aValues));
  SetLength(Result, aMaxPoints);
  if aMaxPoints = 1 then
  begin
    Result[0] := aValues[n - 1];
    Exit;
  end;
  for i := 0 to aMaxPoints - 1 do
    Result[i] := aValues[(Int64(i) * (n - 1)) div (aMaxPoints - 1)];
end;

function sgcTraderSparkPoints(const aCandles: TArray<TsgcTraderCandle>;
  aNowMs, aSpanMs: Int64; aMaxPoints: Integer): TArray<Double>;
var
  i, n: Integer;
  vValues: TArray<Double>;
begin
  SetLength(vValues, Length(aCandles));
  n := 0;
  for i := 0 to High(aCandles) do
  begin
    if (aNowMs > 0) and (aCandles[i].OpenTime < aNowMs - aSpanMs) then
      Continue;
    if IsNan(aCandles[i].Close) or (aCandles[i].Close <= 0) then
      Continue;
    vValues[n] := aCandles[i].Close;
    Inc(n);
  end;
  SetLength(vValues, n);
  Result := sgcTraderReducePoints(vValues, aMaxPoints);
end;

function sgcTraderSymbolCandidates(const aText: string): TArray<string>;

  procedure DoAdd(const aSymbol: string);
  var
    vSymbol: TsgcTraderSymbol;
    i: Integer;
  begin
    if not TsgcTraderSymbol.TryParse(aSymbol, vSymbol) then
      Exit;
    for i := 0 to High(Result) do
      if Result[i] = vSymbol.ToString then
        Exit;
    Result := Result + [vSymbol.ToString];
  end;

var
  vText, vBase, vQuote: string;
  i, vSlash: Integer;
begin
  Result := nil;
  vText := UpperCase(StringReplace(Trim(aText), ' ', '', [rfReplaceAll]));
  vText := StringReplace(vText, '-', '/', [rfReplaceAll]);
  vText := StringReplace(vText, '_', '/', [rfReplaceAll]);
  if vText = '' then
    Exit;
  vSlash := Pos('/', vText);
  if vSlash > 0 then
  begin
    DoAdd(vText);
    vQuote := Copy(vText, vSlash + 1, MaxInt);
    if Pos(':', vQuote) = 0 then
      DoAdd(vText + ':' + vQuote);
    Exit;
  end;
  for i := 0 to High(CS_QUOTES) do
  begin
    vQuote := CS_QUOTES[i];
    if (Length(vText) > Length(vQuote)) and vText.EndsWith(vQuote) then
    begin
      vBase := Copy(vText, 1, Length(vText) - Length(vQuote));
      DoAdd(vBase + '/' + vQuote);
      DoAdd(vBase + '/' + vQuote + ':' + vQuote);
    end;
  end;
  // a bare base asset: against the first quote
  if Result = nil then
  begin
    DoAdd(vText + '/' + CS_QUOTES[0]);
    DoAdd(vText + '/' + CS_QUOTES[0] + ':' + CS_QUOTES[0]);
  end;
end;

function sgcTraderWatchSymbolText(const aSymbol: string): string;
const
  CS_USDT = '/USDT';
  CS_PERP = ' PERP';
var
  vBase, vSlash, vColon: Integer;
  vBaseText, vQuote, vSettle: string;
begin
  Result := aSymbol;
  vColon := Pos(':', aSymbol);
  if vColon = 0 then
  begin
    // spot
    vBase := Length(aSymbol) - Length(CS_USDT);
    if (vBase > 0) and (Copy(aSymbol, vBase + 1, Length(CS_USDT)) = CS_USDT)
    then
      Result := Copy(aSymbol, 1, vBase);
    Exit;
  end;
  // a perpetual BASE/QUOTE:SETTLE, all three parts present
  vSlash := Pos('/', aSymbol);
  if (vSlash <= 1) or (vColon < vSlash + 2) then
    Exit;
  vBaseText := Copy(aSymbol, 1, vSlash - 1);
  vQuote := Copy(aSymbol, vSlash + 1, vColon - vSlash - 1);
  vSettle := Copy(aSymbol, vColon + 1, MaxInt);
  // a dated future (SETTLE-YYMMDD) is not a perpetual
  if (vSettle = '') or (Pos('/', vQuote) > 0) or (Pos(':', vSettle) > 0) or
    (Pos('-', vSettle) > 0) then
    Exit;
  if vSettle <> vQuote then
    Result := vBaseText + '/' + vQuote + ':' + vSettle + CS_PERP
  else if '/' + vQuote = CS_USDT then
    Result := vBaseText + CS_PERP
  else
    Result := vBaseText + '/' + vQuote + CS_PERP;
end;

function sgcTraderWatchColumnWidths(aAvail: Integer;
  const aNeed: TsgcTraderWatchWidths): TsgcTraderWatchWidths;
var
  i, vCore, vUsed, vShown, vShare: Integer;
begin
  Result := aNeed;
  if aAvail <= 0 then
    Exit;
  for i := Low(Result) to High(Result) do
    Result[i] := Max(0, aNeed[i]);
  vCore := Result[CS_TRADER_WATCH_COL_SYMBOL] + Result[CS_TRADER_WATCH_COL_LAST]
    + Result[CS_TRADER_WATCH_COL_CHANGE] + Result[CS_TRADER_WATCH_COL_SPARK];
  if vCore + Result[CS_TRADER_WATCH_COL_VOLUME] > aAvail then
    Result[CS_TRADER_WATCH_COL_VOLUME] := 0;
  vUsed := 0;
  if vCore > aAvail then
  begin
    // too narrow for the four: in proportion, the texts are cut
    for i := Low(Result) to High(Result) do
      if i <> CS_TRADER_WATCH_COL_SPARK then
      begin
        Result[i] := Int64(Result[i]) * aAvail div vCore;
        Inc(vUsed, Result[i]);
      end;
  end
  else
  begin
    vShown := 1;
    for i := Low(Result) to High(Result) do
      if (i <> CS_TRADER_WATCH_COL_SPARK) and (Result[i] > 0) then
        Inc(vShown);
    vShare := (aAvail - vCore - Result[CS_TRADER_WATCH_COL_VOLUME]) div vShown;
    for i := Low(Result) to High(Result) do
      if (i <> CS_TRADER_WATCH_COL_SPARK) and (Result[i] > 0) then
      begin
        Inc(Result[i], vShare);
        Inc(vUsed, Result[i]);
      end;
  end;
  Result[CS_TRADER_WATCH_COL_SPARK] := aAvail - vUsed;
end;

function sgcTraderWatchGate(aNowMs: Int64; var aNextMs: Int64;
  aPeriodMs: Integer): Boolean;
begin
  Result := aNowMs >= aNextMs;
  if Result then
  begin
    aNextMs := aNextMs + aPeriodMs;
    if aNextMs <= aNowMs then
      aNextMs := aNowMs + aPeriodMs;
  end;
end;

function sgcTraderWatchChangedCells(const aOld,
  aNew: TsgcTraderWatchCells): Integer;
begin
  Result := 0;
  if aOld.Last <> aNew.Last then
    Result := Result or CS_TRADER_WATCH_CELL_LAST;
  if aOld.Change <> aNew.Change then
    Result := Result or CS_TRADER_WATCH_CELL_CHANGE;
  if aOld.Volume <> aNew.Volume then
    Result := Result or CS_TRADER_WATCH_CELL_VOLUME;
end;

function sgcTraderWatchSamePoints(const aOld, aNew: TArray<Double>): Boolean;
var
  i: Integer;
begin
  Result := Length(aOld) = Length(aNew);
  if Result then
    for i := 0 to High(aNew) do
      if PInt64(@aOld[i])^ <> PInt64(@aNew[i])^ then
        Exit(False);
end;

function sgcTraderWatchFlashAmount(aAgeMs, aFlashMs, aStepMs: Int64): Double;
begin
  if (aAgeMs < 0) or (aFlashMs <= 0) or (aAgeMs + aStepMs div 2 >= aFlashMs)
  then
    Result := 0
  else
    Result := CS_TRADER_WATCH_FLASH_ALPHA * (1 - aAgeMs / aFlashMs);
end;

end.
