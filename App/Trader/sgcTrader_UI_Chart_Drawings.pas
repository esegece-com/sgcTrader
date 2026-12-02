{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_Chart_Drawings;

{$I sgcVer.inc}
{ The drawings of the chart: horizontal lines, trend lines and Fibonacci
  retracements, anchored in (time, price) so they stay put when the interval
  changes, the chart scrolls or zooms and older bars are loaded. They are
  saved per broker and symbol, not per panel, in
  sgcTraderDataFolder\charts\drawings\<broker>_<symbol>.json as an object
  with the members "version" (1) and "drawings", an array with one object
  per drawing and the members "kind" (hline, trendline or fibonacci), "t1",
  "p1", "t2", "p2" and "color": t1 and t2 are UTC times in ms, p1 and p2
  prices written with '.' and every digit needed to read back the same
  double, color an ARGB unsigned number. TsgcTraderChartDrawingSaver
  coalesces the writes, at most one per second. No VCL. }

interface

uses
  System.SysUtils, System.Math, System.JSON, System.Generics.Collections;

type
  TsgcTraderChartDrawingKind = (tdkHorizontalLine, tdkTrendLine, tdkFibonacci);

  { one drawing: the horizontal line uses Price1 only }
  TsgcTraderChartDrawing = record
    Kind: TsgcTraderChartDrawingKind;
    Time1: Int64;
    Price1: Double;
    Time2: Int64;
    Price2: Double;
    Color: Cardinal;
  end;

  TsgcTraderChartDrawings = TArray<TsgcTraderChartDrawing>;

  TsgcTraderChartFibonacciLevel = record
    Ratio: Double;
    Price: Double;
  end;

  { the coalesced save: Changed after an add, a move end or a delete; Due is
    True when a change waits and the last write is at least
    CS_SGCTRADER_CHART_DRAWING_SAVE_MS old; Written after the write }
  TsgcTraderChartDrawingSaver = class
  private
    FDirty: Boolean;
    FWritten: Boolean;
    FLastWriteMs: Int64;
  public
    procedure Changed;
    function Due(aNowMs: Int64): Boolean;
    procedure Written(aNowMs: Int64);
    property Dirty: Boolean read FDirty;
  end;

const
  CS_SGCTRADER_CHART_DRAWING_SAVE_MS = 1000;
  CS_SGCTRADER_CHART_DRAWINGS_FOLDER = 'drawings';
  CS_SGCTRADER_CHART_FIBONACCI_RATIOS: array [0 .. 6] of Double = (0, 0.236,
    0.382, 0.5, 0.618, 0.786, 1);

  { 'hline', 'trendline', 'fibonacci' (the ids of the sgcCharts JSON) }
function sgcTraderChartDrawingKindId(aKind: TsgcTraderChartDrawingKind): string;
function sgcTraderChartDrawingKindFromId(const aId: string;
  out aKind: TsgcTraderChartDrawingKind): Boolean;
{ the colour of a new drawing: every drawing colour comes from here }
function sgcTraderChartDrawingDefaultColor(aKind: TsgcTraderChartDrawingKind)
  : Cardinal;
function sgcTraderChartDrawingsToJSON(const aDrawings
  : TsgcTraderChartDrawings): string;
{ False when aJSON is not a drawings object; an item of an unknown kind or
  with a price that is not a finite number is skipped, a missing member
  keeps its default (time 0, price 0, the default colour of the kind) }
function sgcTraderChartDrawingsFromJSON(const aJSON: string;
  out aDrawings: TsgcTraderChartDrawings): Boolean;
{ <broker>_<symbol>.json: letters and digits kept, every other run of
  characters one underscore, no leading or trailing underscore }
function sgcTraderChartDrawingsFileName(const aBrokerKey,
  aSymbol: string): string;
{ the levels 0, 23.6, 38.2, 50, 61.8, 78.6 and 100 %: level 0 at the second
  anchor and 100 % at the first one, like sgcCharts draws them }
function sgcTraderChartFibonacciLevels(aPrice1, aPrice2: Double)
  : TArray<TsgcTraderChartFibonacciLevel>;

implementation

const
  CS_KIND_IDS: array [TsgcTraderChartDrawingKind] of string = ('hline',
    'trendline', 'fibonacci');
  CS_KIND_COLORS: array [TsgcTraderChartDrawingKind] of Cardinal = ($FFF0B90B,
    $FF2196F3, $FFAB47BC);
  CS_FILE_NAME_MAX = 120;

function DoFloatText(aValue: Double): string;
var
  vFormat: TFormatSettings;
  vBack: Double;
  i: Integer;
begin
  vFormat := TFormatSettings.Invariant;
  // the shortest text of 15 to 17 digits that reads back the same double
  // (compared as a Double: on Win32 StrToFloat returns an Extended)
  for i := 15 to 17 do
  begin
    Result := FloatToStrF(aValue, ffGeneral, i, 0, vFormat);
    vBack := StrToFloat(Result, vFormat);
    if vBack = aValue then
      Exit;
  end;
end;

function sgcTraderChartDrawingKindId(aKind: TsgcTraderChartDrawingKind): string;
begin
  Result := CS_KIND_IDS[aKind];
end;

function sgcTraderChartDrawingKindFromId(const aId: string;
  out aKind: TsgcTraderChartDrawingKind): Boolean;
var
  k: TsgcTraderChartDrawingKind;
begin
  Result := False;
  aKind := tdkHorizontalLine;
  for k := Low(TsgcTraderChartDrawingKind)
    to High(TsgcTraderChartDrawingKind) do
    if SameText(aId, CS_KIND_IDS[k]) then
    begin
      aKind := k;
      Result := True;
      Exit;
    end;
end;

function sgcTraderChartDrawingDefaultColor(aKind: TsgcTraderChartDrawingKind)
  : Cardinal;
begin
  Result := CS_KIND_COLORS[aKind];
end;

function sgcTraderChartDrawingsToJSON(const aDrawings
  : TsgcTraderChartDrawings): string;
var
  i: Integer;
  oText: TStringBuilder;
begin
  oText := TStringBuilder.Create;
  try
    oText.Append('{"version":1,"drawings":[');
    for i := 0 to High(aDrawings) do
    begin
      if i > 0 then
        oText.Append(',');
      oText.Append('{"kind":"').Append(CS_KIND_IDS[aDrawings[i].Kind]);
      oText.Append('","t1":').Append(IntToStr(aDrawings[i].Time1));
      oText.Append(',"p1":').Append(DoFloatText(aDrawings[i].Price1));
      oText.Append(',"t2":').Append(IntToStr(aDrawings[i].Time2));
      oText.Append(',"p2":').Append(DoFloatText(aDrawings[i].Price2));
      oText.Append(',"color":').Append(UIntToStr(aDrawings[i].Color));
      oText.Append('}');
    end;
    oText.Append(']}');
    Result := oText.ToString;
  finally
    oText.Free;
  end;
end;

function DoReadNumber(aObject: TJSONObject; const aName: string;
  out aValue: TJSONNumber): Boolean;
var
  oValue: TJSONValue;
begin
  oValue := aObject.GetValue(aName);
  Result := oValue is TJSONNumber;
  if Result then
    aValue := TJSONNumber(oValue)
  else
    aValue := nil;
end;

function DoReadTime(aObject: TJSONObject; const aName: string): Int64;
var
  oNumber: TJSONNumber;
begin
  Result := 0;
  if DoReadNumber(aObject, aName, oNumber) then
    try
      Result := oNumber.AsInt64;
    except
      Result := Round(EnsureRange(oNumber.AsDouble, -9.2E18, 9.2E18));
    end;
end;

function DoReadPrice(aObject: TJSONObject; const aName: string;
  out aPrice: Double): Boolean;
var
  oNumber: TJSONNumber;
begin
  aPrice := 0;
  Result := True;
  if DoReadNumber(aObject, aName, oNumber) then
  begin
    aPrice := oNumber.AsDouble;
    Result := not IsNan(aPrice) and not IsInfinite(aPrice);
  end
  else if aObject.GetValue(aName) <> nil then
    Result := False;
end;

function sgcTraderChartDrawingsFromJSON(const aJSON: string;
  out aDrawings: TsgcTraderChartDrawings): Boolean;
var
  i, n: Integer;
  oRoot, oValue: TJSONValue;
  oArray: TJSONArray;
  oItem: TJSONObject;
  oNumber: TJSONNumber;
  vDrawing: TsgcTraderChartDrawing;
  vKind: TsgcTraderChartDrawingKind;
begin
  Result := False;
  aDrawings := nil;
  try
    oRoot := TJSONObject.ParseJSONValue(aJSON);
  except
    oRoot := nil;
  end;
  if oRoot = nil then
    Exit;
  try
    if not(oRoot is TJSONObject) then
      Exit;
    oValue := TJSONObject(oRoot).GetValue('drawings');
    if not(oValue is TJSONArray) then
      Exit;
    oArray := TJSONArray(oValue);
    SetLength(aDrawings, oArray.Count);
    n := 0;
    for i := 0 to oArray.Count - 1 do
    begin
      if not(oArray.Items[i] is TJSONObject) then
        Continue;
      oItem := TJSONObject(oArray.Items[i]);
      oValue := oItem.GetValue('kind');
      if not(oValue is TJSONString) or not sgcTraderChartDrawingKindFromId
        (TJSONString(oValue).Value, vKind) then
        Continue;
      vDrawing := Default (TsgcTraderChartDrawing);
      vDrawing.Kind := vKind;
      vDrawing.Time1 := DoReadTime(oItem, 't1');
      vDrawing.Time2 := DoReadTime(oItem, 't2');
      if not DoReadPrice(oItem, 'p1', vDrawing.Price1) or
        not DoReadPrice(oItem, 'p2', vDrawing.Price2) then
        Continue;
      vDrawing.Color := CS_KIND_COLORS[vKind];
      if DoReadNumber(oItem, 'color', oNumber) then
        vDrawing.Color := Cardinal(EnsureRange(oNumber.AsInt64, Int64(0),
          Int64(High(Cardinal))));
      aDrawings[n] := vDrawing;
      Inc(n);
    end;
    SetLength(aDrawings, n);
    Result := True;
  finally
    oRoot.Free;
  end;
end;

function sgcTraderChartDrawingsFileName(const aBrokerKey,
  aSymbol: string): string;
var
  i: Integer;
  vText: string;
  vGap: Boolean;
  c: Char;
begin
  vText := aBrokerKey + '_' + aSymbol;
  Result := '';
  vGap := False;
  for i := 1 to Length(vText) do
  begin
    c := vText[i];
    if CharInSet(c, ['A' .. 'Z', 'a' .. 'z', '0' .. '9']) then
    begin
      if vGap and (Result <> '') then
        Result := Result + '_';
      vGap := False;
      Result := Result + c;
    end
    else
      vGap := True;
  end;
  if Result = '' then
    Result := 'default';
  if Length(Result) > CS_FILE_NAME_MAX then
    SetLength(Result, CS_FILE_NAME_MAX);
  Result := Result + '.json';
end;

function sgcTraderChartFibonacciLevels(aPrice1, aPrice2: Double)
  : TArray<TsgcTraderChartFibonacciLevel>;
var
  i: Integer;
begin
  SetLength(Result, Length(CS_SGCTRADER_CHART_FIBONACCI_RATIOS));
  for i := 0 to High(Result) do
  begin
    Result[i].Ratio := CS_SGCTRADER_CHART_FIBONACCI_RATIOS[i];
    Result[i].Price := aPrice2 + (aPrice1 - aPrice2) * Result[i].Ratio;
  end;
end;

{ TsgcTraderChartDrawingSaver }

procedure TsgcTraderChartDrawingSaver.Changed;
begin
  FDirty := True;
end;

function TsgcTraderChartDrawingSaver.Due(aNowMs: Int64): Boolean;
begin
  Result := FDirty and
    (not FWritten or (aNowMs - FLastWriteMs >=
    CS_SGCTRADER_CHART_DRAWING_SAVE_MS));
end;

procedure TsgcTraderChartDrawingSaver.Written(aNowMs: Int64);
begin
  FDirty := False;
  FWritten := True;
  FLastWriteMs := aNowMs;
end;

end.
