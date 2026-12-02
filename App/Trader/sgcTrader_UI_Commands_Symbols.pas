{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_Commands_Symbols;

{$I sgcVer.inc}
// The symbols of the command palette (no VCL).
// TsgcTraderSymbolIndex holds the instruments of the brokers, built once per
// instrument registry version (Clear, Add, then the caller sets Version), and
// Match filters it per keystroke: the query, trimmed and case insensitive, is
// a part of the unified symbol, of the base or of the watchlist label (ETH
// PERP for ETH/USDT:USDT). Match scans every entry without allocating per
// entry and keeps the best aMax, at most 20.
// Ranking: an exact match of the base (or of the whole symbol or label)
// first, then the symbols of the watchlist, then the USDT quote before the
// others, then a match at the start; a tie lists the shorter base first, then
// the symbols in order (the spot ETH/USDT before the perpetual ETH/USDT:USDT).
// A palette line is "<pick text>=<caption>": the pick text holds the broker
// key and the symbol (sgcTraderSymbolPickParse); the caption shows the symbol
// and its market (Spot or Perp), plus the broker key when the index holds
// more than one broker.

interface

uses
  System.SysUtils, System.Classes,
  // sgc
  sgcTrader_Types, sgcTrader_UI_Watchlist_Logic;

const
  CS_TRADER_SYMBOL_MAX_RESULTS = 20;

type
  TsgcTraderSymbolEntry = record
    BrokerKey: string;
    Symbol: string;
    // upper case
    Base: string;
    Kind: TsgcTraderMarketKind;
    UsdtQuote: Boolean;
    Caption: string;
    // the upper case symbol, a tab, the upper case label
    Search: string;
    SymbolLength: Integer;
  end;

  TsgcTraderSymbolIndex = class
  private
    FItems: TArray<TsgcTraderSymbolEntry>;
    FCount: Integer;
    FMultiBroker: Boolean;
    FHits: array [0 .. CS_TRADER_SYMBOL_MAX_RESULTS - 1] of Integer;
    FScores: array [0 .. CS_TRADER_SYMBOL_MAX_RESULTS - 1] of Integer;
    FHitCount: Integer;
    function DoScore(const aEntry: TsgcTraderSymbolEntry; const aQuery: string;
      const aWatch: TsgcTraderWatchItems): Integer;
    function DoBefore(aLeft, aLeftScore, aRight, aRightScore: Integer): Boolean;
    function GetEntry(aIndex: Integer): TsgcTraderSymbolEntry;
    function GetHit(aIndex: Integer): Integer;
  public
    procedure Clear;
    // False when aSymbol is no unified symbol
    function Add(const aBrokerKey, aSymbol: string): Boolean;
    // the number of hits, the best first (Hits)
    function Match(const aQuery: string; const aWatch: TsgcTraderWatchItems;
      aMax: Integer = CS_TRADER_SYMBOL_MAX_RESULTS): Integer;
    // the caption of an entry
    function CaptionOf(aIndex: Integer): string;
    // "<pick text>=<caption>" of a hit
    function PaletteLine(aHit: Integer): string;
    property Count: Integer read FCount;
    property Entries[aIndex: Integer]: TsgcTraderSymbolEntry read GetEntry;
    property HitCount: Integer read FHitCount;
    property Hits[aIndex: Integer]: Integer read GetHit;
  end;

function sgcTraderSymbolPickText(const aBrokerKey, aSymbol: string): string;
function sgcTraderSymbolPickParse(const aText: string;
  out aBrokerKey, aSymbol: string): Boolean;

implementation

const
  CS_SCORE_EXACT = 8;
  CS_SCORE_WATCH = 4;
  CS_SCORE_USDT = 2;
  CS_SCORE_START = 1;
  CS_KIND_TEXT: array [TsgcTraderMarketKind] of string = ('Spot', 'Perp');

function sgcTraderSymbolPickText(const aBrokerKey, aSymbol: string): string;
begin
  Result := aBrokerKey + #9 + aSymbol;
end;

function sgcTraderSymbolPickParse(const aText: string;
  out aBrokerKey, aSymbol: string): Boolean;
var
  vPos: Integer;
begin
  vPos := Pos(#9, aText);
  Result := (vPos > 1) and (vPos < Length(aText));
  if Result then
  begin
    aBrokerKey := Copy(aText, 1, vPos - 1);
    aSymbol := Copy(aText, vPos + 1, MaxInt);
  end
  else
  begin
    aBrokerKey := '';
    aSymbol := '';
  end;
end;

procedure TsgcTraderSymbolIndex.Clear;
begin
  FItems := nil;
  FCount := 0;
  FHitCount := 0;
  FMultiBroker := False;
end;

function TsgcTraderSymbolIndex.Add(const aBrokerKey, aSymbol: string): Boolean;
var
  vSymbol: TsgcTraderSymbol;
begin
  Result := TsgcTraderSymbol.TryParse(aSymbol, vSymbol);
  if not Result then
    Exit;
  if FCount = Length(FItems) then
    SetLength(FItems, FCount * 2 + 64);
  if (FCount > 0) and (FItems[0].BrokerKey <> aBrokerKey) then
    FMultiBroker := True;
  FItems[FCount].BrokerKey := aBrokerKey;
  FItems[FCount].Symbol := aSymbol;
  FItems[FCount].Base := UpperCase(vSymbol.Base);
  FItems[FCount].Kind := vSymbol.Kind;
  FItems[FCount].UsdtQuote := SameText(vSymbol.Quote, 'USDT');
  FItems[FCount].Caption := aSymbol + '  ' + CS_KIND_TEXT[vSymbol.Kind];
  FItems[FCount].Search := UpperCase(aSymbol) + #9 +
    UpperCase(sgcTraderWatchSymbolText(aSymbol));
  FItems[FCount].SymbolLength := Length(aSymbol);
  Inc(FCount);
end;

function TsgcTraderSymbolIndex.DoScore(const aEntry: TsgcTraderSymbolEntry;
  const aQuery: string; const aWatch: TsgcTraderWatchItems): Integer;
var
  vPos, vLabelLength, i: Integer;
begin
  vPos := Pos(aQuery, aEntry.Search);
  if vPos = 0 then
    Exit(-1);
  Result := 0;
  vLabelLength := Length(aEntry.Search) - aEntry.SymbolLength - 1;
  if (aEntry.Base = aQuery) or
    ((vPos = 1) and (Length(aQuery) = aEntry.SymbolLength)) or
    ((vLabelLength = Length(aQuery)) and CompareMem(PChar(aEntry.Search) +
    aEntry.SymbolLength + 1, PChar(aQuery), vLabelLength * SizeOf(Char))) then
    Inc(Result, CS_SCORE_EXACT);
  for i := 0 to High(aWatch) do
    if (aWatch[i].Symbol = aEntry.Symbol) and
      (aWatch[i].BrokerKey = aEntry.BrokerKey) then
    begin
      Inc(Result, CS_SCORE_WATCH);
      Break;
    end;
  if aEntry.UsdtQuote then
    Inc(Result, CS_SCORE_USDT);
  // the symbol starts with the base and the label with the symbol's base
  if vPos = 1 then
    Inc(Result, CS_SCORE_START);
end;

function TsgcTraderSymbolIndex.DoBefore(aLeft, aLeftScore, aRight,
  aRightScore: Integer): Boolean;
var
  vCompare: Integer;
begin
  if aLeftScore <> aRightScore then
    Exit(aLeftScore > aRightScore);
  if Length(FItems[aLeft].Base) <> Length(FItems[aRight].Base) then
    Exit(Length(FItems[aLeft].Base) < Length(FItems[aRight].Base));
  vCompare := CompareStr(FItems[aLeft].Symbol, FItems[aRight].Symbol);
  if vCompare = 0 then
    vCompare := CompareStr(FItems[aLeft].BrokerKey, FItems[aRight].BrokerKey);
  Result := vCompare < 0;
end;

function TsgcTraderSymbolIndex.Match(const aQuery: string;
  const aWatch: TsgcTraderWatchItems; aMax: Integer): Integer;
var
  vQuery: string;
  i, j, vScore: Integer;
begin
  FHitCount := 0;
  if aMax > CS_TRADER_SYMBOL_MAX_RESULTS then
    aMax := CS_TRADER_SYMBOL_MAX_RESULTS;
  vQuery := UpperCase(Trim(aQuery));
  if (vQuery = '') or (aMax < 1) then
    Exit(0);
  for i := 0 to FCount - 1 do
  begin
    vScore := DoScore(FItems[i], vQuery, aWatch);
    if vScore < 0 then
      Continue;
    if FHitCount = aMax then
    begin
      // full: the entry replaces the last hit when it ranks before it
      if not DoBefore(i, vScore, FHits[aMax - 1], FScores[aMax - 1]) then
        Continue;
      j := aMax - 1;
    end
    else
    begin
      j := FHitCount;
      Inc(FHitCount);
    end;
    while (j > 0) and DoBefore(i, vScore, FHits[j - 1], FScores[j - 1]) do
    begin
      FHits[j] := FHits[j - 1];
      FScores[j] := FScores[j - 1];
      Dec(j);
    end;
    FHits[j] := i;
    FScores[j] := vScore;
  end;
  Result := FHitCount;
end;

function TsgcTraderSymbolIndex.CaptionOf(aIndex: Integer): string;
begin
  Result := FItems[aIndex].Caption;
  if FMultiBroker then
    Result := Result + '  ' + FItems[aIndex].BrokerKey;
end;

function TsgcTraderSymbolIndex.PaletteLine(aHit: Integer): string;
var
  i: Integer;
begin
  i := FHits[aHit];
  Result := sgcTraderSymbolPickText(FItems[i].BrokerKey, FItems[i].Symbol) + '='
    + CaptionOf(i);
end;

function TsgcTraderSymbolIndex.GetEntry(aIndex: Integer): TsgcTraderSymbolEntry;
begin
  Result := FItems[aIndex];
end;

function TsgcTraderSymbolIndex.GetHit(aIndex: Integer): Integer;
begin
  Result := FHits[aIndex];
end;

end.
