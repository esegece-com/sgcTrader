{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_Chart_Logic;

{$I sgcVer.inc}
{ Logic of the Chart panel, without VCL: the render rules, the interval and
  chart type captions, the X value of the time axis, the price precision of
  the axis labels, the slice of the candle series loaded into the chart, the
  backfill request and the incremental Heikin-Ashi transform.

  The time axis shows local time: X is a TDateTime made of the UTC open time
  plus ONE local offset taken when the history is loaded, so X stays
  monotonic across a daylight saving change. }

interface

uses
  System.SysUtils, System.DateUtils, System.Math,
  // sgc
  sgcTrader_Decimal, sgcTrader_Types, sgcTrader_Candles;

const
  { Phase 0 render rules, kept in this one place until the re-bench says
    otherwise }
  { bars held by the chart buffers (overwrite mode, older history on demand) }
  CS_SGCTRADER_CHART_CAPACITY = 50000;
  { visible bars at start (TimeWindow) }
  CS_SGCTRADER_CHART_START_BARS = 200;
  { zoom out cap }
  CS_SGCTRADER_CHART_MAX_BARS = 2000;
  { min / max decimation of the series }
  CS_SGCTRADER_CHART_DECIMATION = True;
  { repaint cap of the chart until the frame clock rate is known }
  CS_SGCTRADER_CHART_MAX_FPS = 60;
  { bars per backfill request (the Binance page limit) }
  CS_SGCTRADER_CHART_BACKFILL_PAGE = 1000;
  { bars asked beyond the start of the view }
  CS_SGCTRADER_CHART_BACKFILL_MARGIN = 100;
  { a backfill that brought nothing is asked again after this time }
  CS_SGCTRADER_CHART_BACKFILL_RETRY_MS = 3000;
  { bars of history asked once per subscription (end time 0, the newest):
    the candles stream itself only brings the live bar }
  CS_SGCTRADER_CHART_HISTORY_BARS = 500;
  { the history is asked again after this time while the chart holds fewer
    than CS_SGCTRADER_CHART_SHOW_BARS bars (a request that failed) }
  CS_SGCTRADER_CHART_HISTORY_RETRY_MS = 10000;
  { bars before the plot replaces the placeholder: the X range of one bar is
    padded by half a day, which puts the TimeWindow 12 hours after the bar
    and leaves the plot empty }
  CS_SGCTRADER_CHART_SHOW_BARS = 2;
  { bars loaded before the start of the view when the loaded slice leaves
    the newest bars }
  CS_SGCTRADER_CHART_WINDOW_MARGIN = 200;
  CS_SGCTRADER_CHART_DEFAULT_DECIMALS = 2;
  CS_SGCTRADER_CHART_MAX_DECIMALS = 12;

type
  TsgcTraderChartType = (tctCandles, tctOHLC, tctLine, tctHeikinAshi);

  { the slice [FromIndex, FromIndex + Count) of the candle series loaded into
    the chart; AtNewest when it ends with the newest bar }
  TsgcTraderChartWindow = record
    FromIndex: Integer;
    Count: Integer;
    AtNewest: Boolean;
  end;

  { Heikin-Ashi of the loaded slice, recomputed only for the bars that
    changed }
  TsgcTraderChartHeikinAshi = class
  private
    FSource: TArray<TsgcTraderCandle>;
    FItems: TArray<TsgcTraderCandle>;
    FCount: Integer;
    FComputed: Integer;
    function GetItem(aIndex: Integer): TsgcTraderCandle;
    procedure DoCompute(aFrom: Integer);
  public
    { aSource replaces the slice and the first recomputed index is
      returned. When aSource starts with a bar already loaded (same slice,
      or a slice that slid forward) the bars equal to the loaded ones keep
      their values, as the chart buffer keeps them, and only the bars from
      the first different one are computed; else every bar is }
    function Load(const aSource: TArray<TsgcTraderCandle>): Integer;
    { the live last bar: replaces the newest bar when the open time is the
      same, appends it when newer (False when older); only that bar is
      computed }
    function UpdateLast(const aCandle: TsgcTraderCandle): Boolean;
    procedure Clear;
    property Count: Integer read FCount;
    property Items[aIndex: Integer]: TsgcTraderCandle read GetItem; default;
    { bars computed by the last Load or UpdateLast }
    property Computed: Integer read FComputed;
  end;

const
  { the interval buttons of the toolbar }
  CS_SGCTRADER_CHART_INTERVALS: array [0 .. 5] of TsgcTraderInterval = (ti1m,
    ti5m, ti15m, ti1h, ti4h, ti1d);

  { '1m', '5m', '15m', '1h', '4h', '1D' (the day in capitals as the
    terminals write it), the interval name for the others }
function sgcTraderChartIntervalCaption(aInterval: TsgcTraderInterval): string;
{ position in CS_SGCTRADER_CHART_INTERVALS, -1 when it has no button }
function sgcTraderChartIntervalIndex(aInterval: TsgcTraderInterval): Integer;
function sgcTraderChartTypeCaption(aType: TsgcTraderChartType): string;
{ length of a bar in days (the X unit of a date-time axis); a month counts
  30 days }
function sgcTraderChartIntervalDays(aInterval: TsgcTraderInterval): Double;
{ milliseconds of a bar; a month counts 30 days }
function sgcTraderChartIntervalMs(aInterval: TsgcTraderInterval): Int64;
{ seconds shown by aBars bars, for TsgcChart.TimeWindow }
function sgcTraderChartWindowSeconds(aInterval: TsgcTraderInterval;
  aBars: Integer): Double;
{ the local offset (ms) of the time zone at the UTC time aUtcMs }
function sgcTraderChartLocalOffsetMs(aUtcMs: Int64): Int64;
{ X of the time axis for a UTC time in ms, and back }
function sgcTraderChartTimeToX(aTimeMs, aOffsetMs: Int64): Double;
function sgcTraderChartXToTime(aX: Double; aOffsetMs: Int64): Int64;
{ decimals of a price tick: 0.01 gives 2, 0.50 gives 1, 1 and 10 give 0; a
  zero tick gives CS_SGCTRADER_CHART_DEFAULT_DECIMALS }
function sgcTraderChartPriceDecimals(const aTick: TsgcTraderDecimal): Integer;
{ the axis LabelFormat mask: '0' or '0.' followed by aDecimals zeros }
function sgcTraderChartPriceMask(aDecimals: Integer): string;
{ aValue with exactly aDecimals decimals and a '.' separator }
function sgcTraderChartFormatPrice(aValue: Double; aDecimals: Integer): string;
{ the slice of a series of aSeriesCount bars (oldest open time aSeriesOldest)
  for a view that starts at aViewMinTime (0: the view follows the newest
  bars): the newest aCapacity bars, or, when the view starts before them,
  aCapacity bars from CS_SGCTRADER_CHART_WINDOW_MARGIN bars before the view }
function sgcTraderChartWindowFor(aSeriesCount, aCapacity: Integer;
  aSeriesOldest, aIntervalMs, aViewMinTime: Int64): TsgcTraderChartWindow;
{ True when the view starts before the oldest bar of the series: aEndTime is
  the time just before that bar (Binance endTime is inclusive) and aCount
  the missing bars plus CS_SGCTRADER_CHART_BACKFILL_MARGIN, at most
  CS_SGCTRADER_CHART_BACKFILL_PAGE }
function sgcTraderChartBackfill(aViewMinTime, aSeriesOldest, aIntervalMs: Int64;
  out aEndTime: Int64; out aCount: Integer): Boolean;
{ moves aMin so that [aMin, aMax] holds at most aMaxBars bars of aBarDays
  days; True when it was moved }
function sgcTraderChartClampSpan(var aMin: Double; aMax, aBarDays: Double;
  aMaxBars: Integer): Boolean;
{ a chart holding the bars aOld is brought up to aNew by passing aNew[i] to
  UpdateLastOHLC from the returned index to the end, when aNew only slid
  forward from aOld (same bars, the newest one possibly changed, newer ones
  appended; a slide only with full buffers of aCapacity bars); -1 means a
  full reload }
function sgcTraderChartTailStart(const aOld, aNew: TArray<TsgcTraderCandle>;
  aCapacity: Integer): Integer;

{ True when the chart must ask the hub for the candle history of its
  subscription: never asked (aAsked False), or asked at aAskedMs, the chart
  still holds fewer than CS_SGCTRADER_CHART_SHOW_BARS bars (aBars) and
  CS_SGCTRADER_CHART_HISTORY_RETRY_MS passed }
function sgcTraderChartHistoryDue(aAsked: Boolean; aAskedMs, aNowMs: Int64;
  aBars: Integer): Boolean;

implementation

var
  gInvariant: TFormatSettings;

function DoSameCandle(const a, b: TsgcTraderCandle): Boolean;
begin
  Result := (a.OpenTime = b.OpenTime) and (a.Open = b.Open) and
    (a.High = b.High) and (a.Low = b.Low) and (a.Close = b.Close) and
    (a.Volume = b.Volume) and (a.Closed = b.Closed);
end;

function sgcTraderChartIntervalCaption(aInterval: TsgcTraderInterval): string;
begin
  if aInterval = ti1d then
    Result := '1D'
  else
    Result := sgcTraderIntervalToStr(aInterval);
end;

function sgcTraderChartIntervalIndex(aInterval: TsgcTraderInterval): Integer;
var
  i: Integer;
begin
  for i := Low(CS_SGCTRADER_CHART_INTERVALS)
    to High(CS_SGCTRADER_CHART_INTERVALS) do
    if CS_SGCTRADER_CHART_INTERVALS[i] = aInterval then
      Exit(i);
  Result := -1;
end;

function sgcTraderChartTypeCaption(aType: TsgcTraderChartType): string;
begin
  case aType of
    tctOHLC:
      Result := 'OHLC';
    tctLine:
      Result := 'Line';
    tctHeikinAshi:
      Result := 'Heikin-Ashi';
  else
    Result := 'Candles';
  end;
end;

function sgcTraderChartIntervalMs(aInterval: TsgcTraderInterval): Int64;
begin
  Result := sgcTraderIntervalMs(aInterval);
  if Result <= 0 then
    Result := Int64(30) * MSecsPerDay;
end;

function sgcTraderChartIntervalDays(aInterval: TsgcTraderInterval): Double;
begin
  Result := sgcTraderChartIntervalMs(aInterval) / MSecsPerDay;
end;

function sgcTraderChartWindowSeconds(aInterval: TsgcTraderInterval;
  aBars: Integer): Double;
begin
  Result := sgcTraderChartIntervalMs(aInterval) / 1000 * aBars;
end;

function sgcTraderChartLocalOffsetMs(aUtcMs: Int64): Int64;
var
  vUtc, vLocal: TDateTime;
begin
  vUtc := UnixToDateTime(aUtcMs div 1000, True);
  vLocal := TTimeZone.Local.ToLocalTime(vUtc);
  Result := Round((vLocal - vUtc) * MSecsPerDay);
end;

function sgcTraderChartTimeToX(aTimeMs, aOffsetMs: Int64): Double;
begin
  Result := (aTimeMs + aOffsetMs) / MSecsPerDay + UnixDateDelta;
end;

function sgcTraderChartXToTime(aX: Double; aOffsetMs: Int64): Int64;
begin
  Result := Round((aX - UnixDateDelta) * MSecsPerDay) - aOffsetMs;
end;

function sgcTraderChartPriceDecimals(const aTick: TsgcTraderDecimal): Integer;
var
  vMantissa: Int64;
begin
  vMantissa := aTick.Mantissa;
  Result := aTick.Scale;
  if vMantissa = 0 then
    Exit(CS_SGCTRADER_CHART_DEFAULT_DECIMALS);
  while (Result > 0) and (vMantissa mod 10 = 0) do
  begin
    vMantissa := vMantissa div 10;
    Dec(Result);
  end;
  if Result > CS_SGCTRADER_CHART_MAX_DECIMALS then
    Result := CS_SGCTRADER_CHART_MAX_DECIMALS;
end;

function sgcTraderChartPriceMask(aDecimals: Integer): string;
begin
  aDecimals := EnsureRange(aDecimals, 0, CS_SGCTRADER_CHART_MAX_DECIMALS);
  if aDecimals = 0 then
    Result := '0'
  else
    Result := '0.' + StringOfChar('0', aDecimals);
end;

function sgcTraderChartFormatPrice(aValue: Double; aDecimals: Integer): string;
begin
  Result := FormatFloat(sgcTraderChartPriceMask(aDecimals), aValue, gInvariant);
end;

function sgcTraderChartWindowFor(aSeriesCount, aCapacity: Integer;
  aSeriesOldest, aIntervalMs, aViewMinTime: Int64): TsgcTraderChartWindow;
var
  vCount, vFrom: Integer;
  vViewIndex: Int64;
begin
  Result.FromIndex := 0;
  Result.Count := 0;
  Result.AtNewest := True;
  if (aSeriesCount <= 0) or (aCapacity <= 0) then
    Exit;
  vCount := Min(aSeriesCount, aCapacity);
  vFrom := aSeriesCount - vCount;
  if (aViewMinTime > 0) and (vFrom > 0) and (aIntervalMs > 0) then
  begin
    vViewIndex := (aViewMinTime - aSeriesOldest) div aIntervalMs;
    if vViewIndex < vFrom then
      vFrom := Integer(Max(Int64(0),
        vViewIndex - CS_SGCTRADER_CHART_WINDOW_MARGIN));
  end;
  Result.FromIndex := vFrom;
  Result.Count := Min(vCount, aSeriesCount - vFrom);
  Result.AtNewest := vFrom + Result.Count = aSeriesCount;
end;

function sgcTraderChartBackfill(aViewMinTime, aSeriesOldest, aIntervalMs: Int64;
  out aEndTime: Int64; out aCount: Integer): Boolean;
var
  vMissing: Int64;
begin
  aEndTime := 0;
  aCount := 0;
  Result := (aViewMinTime > 0) and (aSeriesOldest > 0) and (aIntervalMs > 0) and
    (aViewMinTime < aSeriesOldest);
  if not Result then
    Exit;
  vMissing := (aSeriesOldest - aViewMinTime + aIntervalMs - 1) div aIntervalMs;
  aCount := Integer(Min(Int64(CS_SGCTRADER_CHART_BACKFILL_PAGE),
    vMissing + CS_SGCTRADER_CHART_BACKFILL_MARGIN));
  aEndTime := aSeriesOldest - 1;
end;

function sgcTraderChartClampSpan(var aMin: Double; aMax, aBarDays: Double;
  aMaxBars: Integer): Boolean;
begin
  Result := (aBarDays > 0) and (aMaxBars > 0) and
    (aMax - aMin > aBarDays * aMaxBars);
  if Result then
    aMin := aMax - aBarDays * aMaxBars;
end;

function sgcTraderChartTailStart(const aOld, aNew: TArray<TsgcTraderCandle>;
  aCapacity: Integer): Integer;
var
  i, k, vLast: Integer;
begin
  Result := -1;
  if (Length(aOld) = 0) or (Length(aNew) = 0) or (Length(aNew) > aCapacity) then
    Exit;
  // offset of the first new bar in the old slice
  k := -1;
  for i := 0 to High(aOld) do
    if aOld[i].OpenTime = aNew[0].OpenTime then
    begin
      k := i;
      Break;
    end
    else if aOld[i].OpenTime > aNew[0].OpenTime then
      Break;
  if k < 0 then
    Exit;
  // a slide drops bars at the head only when the buffers are full
  if (k > 0) and ((Length(aOld) <> aCapacity) or (Length(aNew) <> aCapacity))
  then
    Exit;
  vLast := High(aOld);
  i := vLast - k;
  if (i < 0) or (i > High(aNew)) or (aNew[i].OpenTime <> aOld[vLast].OpenTime)
  then
    Exit;
  Result := i;
  for i := 0 to Result - 1 do
    if not DoSameCandle(aNew[i], aOld[i + k]) then
      Exit(-1);
end;

function sgcTraderChartHistoryDue(aAsked: Boolean; aAskedMs, aNowMs: Int64;
  aBars: Integer): Boolean;
begin
  Result := not aAsked or ((aBars < CS_SGCTRADER_CHART_SHOW_BARS) and
    (aNowMs - aAskedMs >= CS_SGCTRADER_CHART_HISTORY_RETRY_MS));
end;

{ TsgcTraderChartHeikinAshi }

function TsgcTraderChartHeikinAshi.GetItem(aIndex: Integer): TsgcTraderCandle;
begin
  Result := FItems[aIndex];
end;

procedure TsgcTraderChartHeikinAshi.DoCompute(aFrom: Integer);
var
  i: Integer;
begin
  FComputed := 0;
  for i := aFrom to FCount - 1 do
  begin
    if i = 0 then
      // the source itself as previous bar gives Open = (O+C)/2
      FItems[0] := sgcTraderHeikinAshiNext(FSource[0], FSource[0])
    else
      FItems[i] := sgcTraderHeikinAshiNext(FItems[i - 1], FSource[i]);
    Inc(FComputed);
  end;
end;

function TsgcTraderChartHeikinAshi.Load(const aSource
  : TArray<TsgcTraderCandle>): Integer;
var
  i, k, n: Integer;
begin
  n := Length(aSource);
  Result := 0;
  k := -1;
  if (FCount > 0) and (n > 0) then
    for i := 0 to FCount - 1 do
      if FSource[i].OpenTime = aSource[0].OpenTime then
      begin
        k := i;
        Break;
      end
      else if FSource[i].OpenTime > aSource[0].OpenTime then
        Break;
  if k >= 0 then
  begin
    while (Result < n) and (Result + k < FCount) and
      DoSameCandle(aSource[Result], FSource[Result + k]) do
      Inc(Result);
    if k > 0 then
      for i := 0 to Result - 1 do
        FItems[i] := FItems[i + k];
  end;
  FSource := Copy(aSource);
  if Length(FItems) < n then
    SetLength(FItems, n);
  FCount := n;
  DoCompute(Result);
end;

function TsgcTraderChartHeikinAshi.UpdateLast(const aCandle
  : TsgcTraderCandle): Boolean;
begin
  FComputed := 0;
  Result := FCount > 0;
  if not Result then
    Exit;
  if aCandle.OpenTime = FSource[FCount - 1].OpenTime then
    FSource[FCount - 1] := aCandle
  else if aCandle.OpenTime > FSource[FCount - 1].OpenTime then
  begin
    if Length(FSource) <= FCount then
      SetLength(FSource, FCount + 64);
    if Length(FItems) <= FCount then
      SetLength(FItems, FCount + 64);
    FSource[FCount] := aCandle;
    Inc(FCount);
  end
  else
    Exit(False);
  DoCompute(FCount - 1);
end;

procedure TsgcTraderChartHeikinAshi.Clear;
begin
  FSource := nil;
  FItems := nil;
  FCount := 0;
  FComputed := 0;
end;

initialization

gInvariant := TFormatSettings.Invariant;

end.
