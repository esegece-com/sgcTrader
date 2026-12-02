{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Candles;

{$I sgcVer.inc}
{ Candle intervals, candle series and the binary candle cache.

  Intervals are aligned in UTC from the Unix epoch. Weeks start on Monday
  00:00 UTC and months on the 1st at 00:00 UTC, as Binance, Bybit and OKX do.

  TsgcTraderCandleSeries holds one broker + symbol + interval. It is thread
  safe: every public method may be called from any thread. The writers
  (MergeHistory, ApplyLive, ApplyTrade, MaxCandles setter) are normally the
  engine thread or a REST worker, the readers (Count, OldestOpenTime,
  NewestOpenTime, Version, Rejected, GetGaps, CopyRange, CopyLast,
  LastCandle) are normally the UI. There are no callbacks; readers poll
  Version.

  Gaps are missing open times the series knows about:
  - ApplyLive / ApplyTrade record the skipped intervals when a newer candle
  arrives more than one interval after the last one.
  - MergeHistory records the hole between the stored range and a page that
  neither overlaps nor touches it (for example cache + latest page).
  - Holes inside one history page are not gaps: the exchange is
  authoritative for the range a page covers, from its first to its last
  open time. Merging a page removes (or trims) every gap inside that
  range.

  TsgcTraderCandleCache is stateless after construction; Load and Save may
  be called from any thread. }

interface

uses
{$IFDEF MSWINDOWS}
  Winapi.Windows,
{$ENDIF}
  System.SysUtils, System.Classes, System.SyncObjs, System.Math,
  System.Generics.Defaults, System.Generics.Collections,
  // sgc
  sgcTrader_Types;

const
  CsgcTraderMaxCandles = 200000;
  CsgcTraderCandleCacheMagic = $43545353; // 'SSTC' little endian
  CsgcTraderCandleCacheVersion = 1;
  CsgcTraderCandleCacheHeaderSize = 20;
  CsgcTraderCandleCacheRecordSize = 48;
  CsgcTraderCandleCacheExt = '.candles';
  // newest bars per series in a cache file
  CsgcTraderCandleCacheBars = 5000;
  // a cache older than this many bars is not loaded (full reload)
  CsgcTraderCandleCacheGapBars = 1000;
  // the longest wait of the cache destructor for the queued writes
  CsgcTraderCandleCacheFlushMs = 5000;

type
  TsgcTraderInterval = (ti1s, ti1m, ti3m, ti5m, ti15m, ti30m, ti1h, ti2h, ti4h,
    ti6h, ti12h, ti1d, ti1w, ti1Mo);

  { inclusive range of missing open times }
  TsgcTraderCandleGap = record
    FromOpenTime: Int64;
    ToOpenTime: Int64;
  end;

  TsgcTraderCandleSeries = class
  private
    FLock: TLightweightMREW;
    FBroker: string;
    FSymbol: string;
    FInterval: TsgcTraderInterval;
    FItems: TArray<TsgcTraderCandle>;
    FHead: Integer;
    FCount: Integer;
    FGaps: TArray<TsgcTraderCandleGap>;
    FMaxCandles: Integer;
    FVersion: Int64;
    FRejected: Int64;
    function DoFind(aOpenTime: Int64; out aIndex: Integer): Boolean;
    function DoPrev(aOpenTime: Int64): Int64;
    function DoNext(aOpenTime: Int64): Int64;
    procedure DoAddGap(aFrom, aTo: Int64; aAtFront: Boolean);
    function DoCoverGaps(aFrom, aTo: Int64): Boolean;
    procedure DoAppend(const aCandle: TsgcTraderCandle);
    procedure DoAppendNewer(const aCandle: TsgcTraderCandle);
    procedure DoTrim;
    function GetCount: Integer;
    function GetOldestOpenTime: Int64;
    function GetNewestOpenTime: Int64;
    function GetVersion: Int64;
    function GetRejected: Int64;
    function GetMaxCandles: Integer;
    procedure SetMaxCandles(const Value: Integer);
  public
    constructor Create(const aBroker, aSymbol: string;
      aInterval: TsgcTraderInterval;
      aMaxCandles: Integer = CsgcTraderMaxCandles);
    { Merges a history page given in any order. Duplicated open times are
      resolved with the precedence rule (the later one wins unless the kept
      one is Closed and the later one is not). Returns the number of
      candles rejected because their OpenTime is not aligned. }
    function MergeHistory(const aCandles: array of TsgcTraderCandle): Integer;
    { Live kline update. Returns True when the series changed. }
    function ApplyLive(const aCandle: TsgcTraderCandle): Boolean;
    { Builds candles from trades. A trade in a newer interval closes the last
      candle and opens a new one; trades older than the last candle, or
      into a Closed last candle, are ignored. Returns True when the series
      changed. }
    function ApplyTrade(aPrice: Double; aQty: Double; aTimeMs: Int64): Boolean;
    { removes every candle and gap (a full reload); the version moves }
    procedure Clear;
    function GetGaps: TArray<TsgcTraderCandleGap>;
    { aFromIndex and aCount are clamped to the stored range }
    function CopyRange(aFromIndex, aCount: Integer): TArray<TsgcTraderCandle>;
    function CopyLast(aCount: Integer): TArray<TsgcTraderCandle>;
    function LastCandle(out aCandle: TsgcTraderCandle): Boolean;
    property Broker: string read FBroker;
    property Symbol: string read FSymbol;
    property Interval: TsgcTraderInterval read FInterval;
    property Count: Integer read GetCount;
    { 0 when Count = 0 }
    property OldestOpenTime: Int64 read GetOldestOpenTime;
    property NewestOpenTime: Int64 read GetNewestOpenTime;
    property Version: Int64 read GetVersion;
    { total of misaligned candles rejected by MergeHistory and ApplyLive }
    property Rejected: Int64 read GetRejected;
    property MaxCandles: Integer read GetMaxCandles write SetMaxCandles;
  end;

  { a write queued by TsgcTraderCandleCache.SaveAsync }
  TsgcTraderCandleCacheJob = record
    Broker: string;
    Symbol: string;
    Interval: TsgcTraderInterval;
    Candles: TArray<TsgcTraderCandle>;
  end;

  TsgcTraderCandleCache = class
  private
    FBaseFolder: string;
    FMaxCandles: Integer;
    // writer thread (created by the first SaveAsync): FLock guards FJobs,
    // FBusy and FStopping; one job per file, the newest one wins
    FLock: TCriticalSection;
    FJobs: TDictionary<string, TsgcTraderCandleCacheJob>;
    FWake: TEvent;
    FWriter: TThread;
    FBusy: Boolean;
    FStopping: Boolean;
    FWritten: Int64;
    function DoWrite(const aBroker, aSymbol: string;
      aInterval: TsgcTraderInterval;
      const aCandles: TArray<TsgcTraderCandle>): Boolean;
    procedure DoWriterLoop;
    function GetWritten: Int64;
  public
    constructor Create(const aBaseFolder: string;
      aMaxCandles: Integer = CsgcTraderMaxCandles);
    { waits for the queued writes (at most CsgcTraderCandleCacheFlushMs) and
      ends the writer thread }
    destructor Destroy; override;
    function FileNameFor(const aBroker, aSymbol: string;
      aInterval: TsgcTraderInterval): string;
    { Merges the cached candles into aSeries. Returns False when there is no
      file, it cannot be opened, or it is invalid (bad magic, version,
      interval, size, misaligned or misordered data); an invalid file is
      deleted. }
    function Load(aSeries: TsgcTraderCandleSeries): Boolean;
    { Writes the newest MaxCandles Closed candles of aSeries to a temp file
      and replaces the cache file atomically. Returns False on any IO
      error (for example the file is in use). }
    function Save(aSeries: TsgcTraderCandleSeries): Boolean;
    property BaseFolder: string read FBaseFolder;
    { any thread: copies the newest MaxCandles closed candles of aSeries and
      queues the write (Save) on the writer thread; never does file IO on
      the calling thread }
    procedure SaveAsync(aSeries: TsgcTraderCandleSeries);
    { waits until every queued write is done; False on timeout }
    function Flush(aTimeoutMs: Cardinal): Boolean;
    property MaxCandles: Integer read FMaxCandles;
    { writes done by the writer thread }
    property Written: Int64 read GetWritten;
  end;

  { 0 for ti1Mo (calendar month) }
  { backfill of a cached series: the bars from aNewestOpenTime (the newest
    cached bar, included so the page overlaps it) to the bar open at aNowMs,
    at least 2; 0 when that is more than aWindow bars (the cache is older than
    the page: a merge would leave a hole, reload the series in full) }
function sgcTraderCandleGapCount(aNewestOpenTime, aNowMs: Int64;
  aInterval: TsgcTraderInterval; aWindow: Integer): Integer;
function sgcTraderIntervalMs(aInterval: TsgcTraderInterval): Int64;
function sgcTraderOpenTimeFor(aTimeMs: Int64;
  aInterval: TsgcTraderInterval): Int64;
{ open time of the interval that follows the one containing aTimeMs }
function sgcTraderNextOpenTime(aTimeMs: Int64;
  aInterval: TsgcTraderInterval): Int64;
function sgcTraderIsAligned(aTimeMs: Int64;
  aInterval: TsgcTraderInterval): Boolean;
{ '1s', '1m', ..., '1d', '1w', '1M'; case sensitive ('1m' minute, '1M' month) }
function sgcTraderIntervalToStr(aInterval: TsgcTraderInterval): string;
function sgcTraderTryStrToInterval(const S: string;
  out aInterval: TsgcTraderInterval): Boolean;

{ Heikin-Ashi: Close = (O+H+L+C)/4, Open = (prev HA Open + prev HA Close)/2
  (first: (O+C)/2 of the source), High = Max(H, Open, Close),
  Low = Min(L, Open, Close). OpenTime, Volume and Closed are copied. }
function sgcTraderHeikinAshi(const aSource: array of TsgcTraderCandle)
  : TArray<TsgcTraderCandle>;
{ incremental variant: HA candle of aSource given the previous HA candle,
  for example the live last candle }
function sgcTraderHeikinAshiNext(const aPrevHA, aSource: TsgcTraderCandle)
  : TsgcTraderCandle;

implementation

uses
  // sgc
  sgcTrader_Log;

const
  CDayMs = Int64(86400000);
  CWeekMs = 7 * CDayMs;
  CWeekOffsetMs = 4 * CDayMs; // 1970-01-05 00:00 UTC was a Monday

  CIntervalMs: array [TsgcTraderInterval] of Int64 = (1000, 60000, 180000,
    300000, 900000, 1800000, 3600000, 7200000, 14400000, 21600000, 43200000,
    86400000, 604800000, 0);

  CIntervalNames: array [TsgcTraderInterval] of string = ('1s', '1m', '3m',
    '5m', '15m', '30m', '1h', '2h', '4h', '6h', '12h', '1d', '1w', '1M');

  { file name tokens: the file system is case insensitive, so the month
    cannot share '1m' with the minute }
  CIntervalFileTokens: array [TsgcTraderInterval] of string = ('1s', '1m', '3m',
    '5m', '15m', '30m', '1h', '2h', '4h', '6h', '12h', '1d', '1w', '1mo');

type
  TsgcTraderCandleOrder = record
    Candle: TsgcTraderCandle;
    Order: Integer;
  end;

  TsgcTraderCandleCacheHeader = packed record
    Magic: UInt32;
    Version: UInt32;
    Interval: UInt32;
    RecordSize: UInt32;
    Count: Int32;
  end;

  TsgcTraderCandleCacheRecord = packed record
    OpenTime: Int64;
    Open: Double;
    High: Double;
    Low: Double;
    Close: Double;
    Volume: Double;
  end;

function DoFloorDiv(a, b: Int64): Int64;
begin
  // b > 0
  Result := a div b;
  if (a mod b <> 0) and (a < 0) then
    Dec(Result);
end;

function DoDaysFromCivil(aYear, aMonth, aDay: Int64): Int64;
var
  vEra, vYoe, vDoy, vDoe, vMp: Int64;
begin
  if aMonth <= 2 then
    Dec(aYear);
  vEra := DoFloorDiv(aYear, 400);
  vYoe := aYear - vEra * 400;
  if aMonth > 2 then
    vMp := aMonth - 3
  else
    vMp := aMonth + 9;
  vDoy := (153 * vMp + 2) div 5 + aDay - 1;
  vDoe := vYoe * 365 + vYoe div 4 - vYoe div 100 + vDoy;
  Result := vEra * 146097 + vDoe - 719468;
end;

procedure DoCivilFromDays(aDays: Int64; out aYear, aMonth: Int64);
var
  vEra, vDoe, vYoe, vDoy, vMp: Int64;
begin
  aDays := aDays + 719468;
  vEra := DoFloorDiv(aDays, 146097);
  vDoe := aDays - vEra * 146097;
  vYoe := (vDoe - vDoe div 1460 + vDoe div 36524 - vDoe div 146096) div 365;
  aYear := vYoe + vEra * 400;
  vDoy := vDoe - (365 * vYoe + vYoe div 4 - vYoe div 100);
  vMp := (5 * vDoy + 2) div 153;
  if vMp < 10 then
    aMonth := vMp + 3
  else
    aMonth := vMp - 9;
  if aMonth <= 2 then
    Inc(aYear);
end;

function sgcTraderIntervalMs(aInterval: TsgcTraderInterval): Int64;
begin
  Result := CIntervalMs[aInterval];
end;

function sgcTraderOpenTimeFor(aTimeMs: Int64;
  aInterval: TsgcTraderInterval): Int64;
var
  vYear, vMonth: Int64;
begin
  case aInterval of
    ti1w:
      Result := DoFloorDiv(aTimeMs - CWeekOffsetMs, CWeekMs) * CWeekMs +
        CWeekOffsetMs;
    ti1Mo:
      begin
        DoCivilFromDays(DoFloorDiv(aTimeMs, CDayMs), vYear, vMonth);
        Result := DoDaysFromCivil(vYear, vMonth, 1) * CDayMs;
      end;
  else
    Result := DoFloorDiv(aTimeMs, CIntervalMs[aInterval]) * CIntervalMs
      [aInterval];
  end;
end;

function sgcTraderNextOpenTime(aTimeMs: Int64;
  aInterval: TsgcTraderInterval): Int64;
var
  vYear, vMonth: Int64;
begin
  if aInterval = ti1Mo then
  begin
    DoCivilFromDays(DoFloorDiv(aTimeMs, CDayMs), vYear, vMonth);
    if vMonth = 12 then
    begin
      Inc(vYear);
      vMonth := 1;
    end
    else
      Inc(vMonth);
    Result := DoDaysFromCivil(vYear, vMonth, 1) * CDayMs;
  end
  else
    Result := sgcTraderOpenTimeFor(aTimeMs, aInterval) + CIntervalMs[aInterval];
end;

function sgcTraderIsAligned(aTimeMs: Int64;
  aInterval: TsgcTraderInterval): Boolean;
begin
  Result := sgcTraderOpenTimeFor(aTimeMs, aInterval) = aTimeMs;
end;

function sgcTraderIntervalToStr(aInterval: TsgcTraderInterval): string;
begin
  Result := CIntervalNames[aInterval];
end;

function sgcTraderTryStrToInterval(const S: string;
  out aInterval: TsgcTraderInterval): Boolean;
var
  i: TsgcTraderInterval;
begin
  for i := Low(TsgcTraderInterval) to High(TsgcTraderInterval) do
    if CIntervalNames[i] = S then
    begin
      aInterval := i;
      Exit(True);
    end;
  aInterval := ti1m;
  Result := False;
end;

function sgcTraderHeikinAshiNext(const aPrevHA, aSource: TsgcTraderCandle)
  : TsgcTraderCandle;
begin
  Result := aSource;
  Result.Close := (aSource.Open + aSource.High + aSource.Low +
    aSource.Close) / 4;
  Result.Open := (aPrevHA.Open + aPrevHA.Close) / 2;
  Result.High := Max(aSource.High, Max(Result.Open, Result.Close));
  Result.Low := Min(aSource.Low, Min(Result.Open, Result.Close));
end;

function sgcTraderHeikinAshi(const aSource: array of TsgcTraderCandle)
  : TArray<TsgcTraderCandle>;
var
  i: Integer;
begin
  SetLength(Result, Length(aSource));
  if Length(aSource) = 0 then
    Exit;
  // the source itself as previous candle gives Open = (O+C)/2
  Result[0] := sgcTraderHeikinAshiNext(aSource[0], aSource[0]);
  for i := 1 to High(aSource) do
    Result[i] := sgcTraderHeikinAshiNext(Result[i - 1], aSource[i]);
end;

function DoCanReplace(const aStored, aIncoming: TsgcTraderCandle): Boolean;
begin
  Result := not(aStored.Closed and not aIncoming.Closed);
end;

function DoSameCandle(const a, b: TsgcTraderCandle): Boolean;
begin
  Result := (a.OpenTime = b.OpenTime) and (a.Open = b.Open) and
    (a.High = b.High) and (a.Low = b.Low) and (a.Close = b.Close) and
    (a.Volume = b.Volume) and (a.Closed = b.Closed);
end;

function DoSortDedupe(const aCandles: TArray<TsgcTraderCandle>)
  : TArray<TsgcTraderCandle>;
var
  vItems: TArray<TsgcTraderCandleOrder>;
  i, n: Integer;
begin
  SetLength(vItems, Length(aCandles));
  for i := 0 to High(aCandles) do
  begin
    vItems[i].Candle := aCandles[i];
    vItems[i].Order := i;
  end;
  TArray.Sort<TsgcTraderCandleOrder>(vItems,
    TComparer<TsgcTraderCandleOrder>.Construct(
    function(const L, R: TsgcTraderCandleOrder): Integer
    begin
      if L.Candle.OpenTime < R.Candle.OpenTime then
        Result := -1
      else if L.Candle.OpenTime > R.Candle.OpenTime then
        Result := 1
      else
        Result := CompareValue(L.Order, R.Order);
    end));
  SetLength(Result, Length(vItems));
  n := 0;
  for i := 0 to High(vItems) do
  begin
    if (n > 0) and (Result[n - 1].OpenTime = vItems[i].Candle.OpenTime) then
    begin
      if DoCanReplace(Result[n - 1], vItems[i].Candle) then
        Result[n - 1] := vItems[i].Candle;
    end
    else
    begin
      Result[n] := vItems[i].Candle;
      Inc(n);
    end;
  end;
  SetLength(Result, n);
end;

{ TsgcTraderCandleSeries }

constructor TsgcTraderCandleSeries.Create(const aBroker, aSymbol: string;
aInterval: TsgcTraderInterval; aMaxCandles: Integer);
begin
  inherited Create;
  if aMaxCandles < 1 then
    raise EArgumentOutOfRangeException.Create('MaxCandles must be >= 1');
  FBroker := aBroker;
  FSymbol := aSymbol;
  FInterval := aInterval;
  FMaxCandles := aMaxCandles;
end;

function TsgcTraderCandleSeries.DoFind(aOpenTime: Int64;
out aIndex: Integer): Boolean;
var
  vLo, vHi, vMid: Integer;
  vTime: Int64;
begin
  vLo := 0;
  vHi := FCount - 1;
  while vLo <= vHi do
  begin
    vMid := (vLo + vHi) shr 1;
    vTime := FItems[FHead + vMid].OpenTime;
    if vTime < aOpenTime then
      vLo := vMid + 1
    else if vTime > aOpenTime then
      vHi := vMid - 1
    else
    begin
      aIndex := vMid;
      Exit(True);
    end;
  end;
  aIndex := vLo;
  Result := False;
end;

function TsgcTraderCandleSeries.DoPrev(aOpenTime: Int64): Int64;
begin
  Result := sgcTraderOpenTimeFor(aOpenTime - 1, FInterval);
end;

function TsgcTraderCandleSeries.DoNext(aOpenTime: Int64): Int64;
begin
  Result := sgcTraderNextOpenTime(aOpenTime, FInterval);
end;

procedure TsgcTraderCandleSeries.DoAddGap(aFrom, aTo: Int64; aAtFront: Boolean);
var
  vGap: TsgcTraderCandleGap;
begin
  vGap.FromOpenTime := aFrom;
  vGap.ToOpenTime := aTo;
  if aAtFront then
    Insert(vGap, FGaps, 0)
  else
    Insert(vGap, FGaps, Length(FGaps));
end;

function TsgcTraderCandleSeries.DoCoverGaps(aFrom, aTo: Int64): Boolean;
var
  vGaps: TArray<TsgcTraderCandleGap>;
  i, n: Integer;
begin
  Result := False;
  if Length(FGaps) = 0 then
    Exit;
  SetLength(vGaps, Length(FGaps) * 2);
  n := 0;
  for i := 0 to High(FGaps) do
  begin
    if (FGaps[i].ToOpenTime < aFrom) or (FGaps[i].FromOpenTime > aTo) then
    begin
      vGaps[n] := FGaps[i];
      Inc(n);
    end
    else
    begin
      Result := True;
      if FGaps[i].FromOpenTime < aFrom then
      begin
        vGaps[n].FromOpenTime := FGaps[i].FromOpenTime;
        vGaps[n].ToOpenTime := DoPrev(aFrom);
        Inc(n);
      end;
      if FGaps[i].ToOpenTime > aTo then
      begin
        vGaps[n].FromOpenTime := DoNext(aTo);
        vGaps[n].ToOpenTime := FGaps[i].ToOpenTime;
        Inc(n);
      end;
    end;
  end;
  SetLength(vGaps, n);
  FGaps := vGaps;
end;

procedure TsgcTraderCandleSeries.DoAppend(const aCandle: TsgcTraderCandle);
begin
  if FHead + FCount >= Length(FItems) then
  begin
    // compact when the dropped head is worth it, grow otherwise
    if (FHead > 0) and (FHead >= Length(FItems) div 8) then
    begin
      if FCount > 0 then
        Move(FItems[FHead], FItems[0], FCount * SizeOf(TsgcTraderCandle));
      FHead := 0;
    end
    else
      SetLength(FItems, Max(64, Length(FItems) * 2));
  end;
  FItems[FHead + FCount] := aCandle;
  Inc(FCount);
end;

procedure TsgcTraderCandleSeries.DoAppendNewer(const aCandle: TsgcTraderCandle);
var
  vNext: Int64;
begin
  if FCount > 0 then
  begin
    vNext := DoNext(FItems[FHead + FCount - 1].OpenTime);
    if aCandle.OpenTime > vNext then
      DoAddGap(vNext, DoPrev(aCandle.OpenTime), False);
  end;
  DoAppend(aCandle);
  DoTrim;
end;

procedure TsgcTraderCandleSeries.DoTrim;
var
  vDrop, i, n: Integer;
  vOldest: Int64;
begin
  if FCount <= FMaxCandles then
    Exit;
  vDrop := FCount - FMaxCandles;
  Inc(FHead, vDrop);
  Dec(FCount, vDrop);
  vOldest := FItems[FHead].OpenTime;
  n := 0;
  for i := 0 to High(FGaps) do
    if FGaps[i].ToOpenTime >= vOldest then
    begin
      FGaps[n] := FGaps[i];
      Inc(n);
    end;
  SetLength(FGaps, n);
end;

function TsgcTraderCandleSeries.MergeHistory(const aCandles
  : array of TsgcTraderCandle): Integer;
var
  vIn, vOut: TArray<TsgcTraderCandle>;
  vSorted, vChanged: Boolean;
  vOldest, vNewest: Int64;
  vHoleOlder, vHoleNewer: Boolean;
  i, j, k, n: Integer;
begin
  Result := 0;
  SetLength(vIn, Length(aCandles));
  n := 0;
  vSorted := True;
  for i := 0 to High(aCandles) do
    if sgcTraderIsAligned(aCandles[i].OpenTime, FInterval) then
    begin
      if (n > 0) and (aCandles[i].OpenTime <= vIn[n - 1].OpenTime) then
        vSorted := False;
      vIn[n] := aCandles[i];
      Inc(n);
    end
    else
      Inc(Result);
  SetLength(vIn, n);
  if not vSorted then
    vIn := DoSortDedupe(vIn);
  n := Length(vIn);

  FLock.BeginWrite;
  try
    Inc(FRejected, Result);
    if n = 0 then
      Exit;
    vChanged := False;
    vHoleOlder := False;
    vHoleNewer := False;
    vOldest := 0;
    vNewest := 0;
    if FCount = 0 then
    begin
      FItems := vIn;
      FHead := 0;
      FCount := n;
      vChanged := True;
    end
    else
    begin
      vOldest := FItems[FHead].OpenTime;
      vNewest := FItems[FHead + FCount - 1].OpenTime;
      vHoleOlder := DoNext(vIn[n - 1].OpenTime) < vOldest;
      vHoleNewer := vIn[0].OpenTime > DoNext(vNewest);
      SetLength(vOut, FCount + n);
      i := 0;
      j := 0;
      k := 0;
      while (i < FCount) and (j < n) do
      begin
        if FItems[FHead + i].OpenTime < vIn[j].OpenTime then
        begin
          vOut[k] := FItems[FHead + i];
          Inc(i);
        end
        else if FItems[FHead + i].OpenTime > vIn[j].OpenTime then
        begin
          vOut[k] := vIn[j];
          Inc(j);
          vChanged := True;
        end
        else
        begin
          if DoCanReplace(FItems[FHead + i], vIn[j]) then
          begin
            if not DoSameCandle(FItems[FHead + i], vIn[j]) then
              vChanged := True;
            vOut[k] := vIn[j];
          end
          else
            vOut[k] := FItems[FHead + i];
          Inc(i);
          Inc(j);
        end;
        Inc(k);
      end;
      while i < FCount do
      begin
        vOut[k] := FItems[FHead + i];
        Inc(i);
        Inc(k);
      end;
      while j < n do
      begin
        vOut[k] := vIn[j];
        Inc(j);
        Inc(k);
        vChanged := True;
      end;
      if vChanged then
      begin
        SetLength(vOut, k);
        FItems := vOut;
        FHead := 0;
        FCount := k;
      end;
    end;
    if DoCoverGaps(vIn[0].OpenTime, vIn[n - 1].OpenTime) then
      vChanged := True;
    if vHoleOlder then
      DoAddGap(DoNext(vIn[n - 1].OpenTime), DoPrev(vOldest), True);
    if vHoleNewer then
      DoAddGap(DoNext(vNewest), DoPrev(vIn[0].OpenTime), False);
    if vChanged then
    begin
      DoTrim;
      Inc(FVersion);
    end;
  finally
    FLock.EndWrite;
  end;
end;

function TsgcTraderCandleSeries.ApplyLive(const aCandle
  : TsgcTraderCandle): Boolean;
var
  vIndex: Integer;
  vLast: Int64;
begin
  Result := False;
  if not sgcTraderIsAligned(aCandle.OpenTime, FInterval) then
  begin
    FLock.BeginWrite;
    try
      Inc(FRejected);
    finally
      FLock.EndWrite;
    end;
    Exit;
  end;
  FLock.BeginWrite;
  try
    if FCount = 0 then
    begin
      DoAppend(aCandle);
      Result := True;
    end
    else
    begin
      vLast := FItems[FHead + FCount - 1].OpenTime;
      if aCandle.OpenTime > vLast then
      begin
        DoAppendNewer(aCandle);
        Result := True;
      end
      else if aCandle.OpenTime = vLast then
      begin
        vIndex := FHead + FCount - 1;
        if DoCanReplace(FItems[vIndex], aCandle) and
          not DoSameCandle(FItems[vIndex], aCandle) then
        begin
          FItems[vIndex] := aCandle;
          Result := True;
        end;
      end
      else if DoFind(aCandle.OpenTime, vIndex) then
      begin
        // older: only replaces a candle that is not closed yet
        vIndex := FHead + vIndex;
        if not FItems[vIndex].Closed and not DoSameCandle(FItems[vIndex],
          aCandle) then
        begin
          FItems[vIndex] := aCandle;
          Result := True;
        end;
      end;
    end;
    if Result then
      Inc(FVersion);
  finally
    FLock.EndWrite;
  end;
end;

function TsgcTraderCandleSeries.ApplyTrade(aPrice: Double; aQty: Double;
aTimeMs: Int64): Boolean;
var
  vOpenTime: Int64;
  vIndex: Integer;
  vCandle: TsgcTraderCandle;
begin
  Result := False;
  if (aPrice <= 0) or (aQty < 0) then
    Exit;
  vOpenTime := sgcTraderOpenTimeFor(aTimeMs, FInterval);
  vCandle.OpenTime := vOpenTime;
  vCandle.Open := aPrice;
  vCandle.High := aPrice;
  vCandle.Low := aPrice;
  vCandle.Close := aPrice;
  vCandle.Volume := aQty;
  vCandle.Closed := False;
  FLock.BeginWrite;
  try
    if FCount = 0 then
    begin
      DoAppend(vCandle);
      Result := True;
    end
    else
    begin
      vIndex := FHead + FCount - 1;
      if vOpenTime = FItems[vIndex].OpenTime then
      begin
        if not FItems[vIndex].Closed then
        begin
          if aPrice > FItems[vIndex].High then
            FItems[vIndex].High := aPrice;
          if aPrice < FItems[vIndex].Low then
            FItems[vIndex].Low := aPrice;
          FItems[vIndex].Close := aPrice;
          FItems[vIndex].Volume := FItems[vIndex].Volume + aQty;
          Result := True;
        end;
      end
      else if vOpenTime > FItems[vIndex].OpenTime then
      begin
        FItems[vIndex].Closed := True;
        DoAppendNewer(vCandle);
        Result := True;
      end;
    end;
    if Result then
      Inc(FVersion);
  finally
    FLock.EndWrite;
  end;
end;

procedure TsgcTraderCandleSeries.Clear;
begin
  FLock.BeginWrite;
  try
    FItems := nil;
    FHead := 0;
    FCount := 0;
    FGaps := nil;
    Inc(FVersion);
  finally
    FLock.EndWrite;
  end;
end;

function TsgcTraderCandleSeries.GetGaps: TArray<TsgcTraderCandleGap>;
begin
  FLock.BeginRead;
  try
    Result := Copy(FGaps);
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderCandleSeries.CopyRange(aFromIndex, aCount: Integer)
  : TArray<TsgcTraderCandle>;
var
  vCount: Integer;
begin
  Result := nil;
  if aFromIndex < 0 then
    aFromIndex := 0;
  FLock.BeginRead;
  try
    if aFromIndex >= FCount then
      Exit;
    vCount := Min(aCount, FCount - aFromIndex);
    if vCount <= 0 then
      Exit;
    SetLength(Result, vCount);
    Move(FItems[FHead + aFromIndex], Result[0],
      vCount * SizeOf(TsgcTraderCandle));
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderCandleSeries.CopyLast(aCount: Integer)
  : TArray<TsgcTraderCandle>;
var
  vCount: Integer;
begin
  Result := nil;
  FLock.BeginRead;
  try
    vCount := Min(aCount, FCount);
    if vCount <= 0 then
      Exit;
    SetLength(Result, vCount);
    Move(FItems[FHead + FCount - vCount], Result[0],
      vCount * SizeOf(TsgcTraderCandle));
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderCandleSeries.LastCandle(out aCandle
  : TsgcTraderCandle): Boolean;
begin
  FLock.BeginRead;
  try
    Result := FCount > 0;
    if Result then
      aCandle := FItems[FHead + FCount - 1]
    else
      aCandle := Default (TsgcTraderCandle);
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderCandleSeries.GetCount: Integer;
begin
  FLock.BeginRead;
  try
    Result := FCount;
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderCandleSeries.GetOldestOpenTime: Int64;
begin
  FLock.BeginRead;
  try
    if FCount > 0 then
      Result := FItems[FHead].OpenTime
    else
      Result := 0;
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderCandleSeries.GetNewestOpenTime: Int64;
begin
  FLock.BeginRead;
  try
    if FCount > 0 then
      Result := FItems[FHead + FCount - 1].OpenTime
    else
      Result := 0;
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderCandleSeries.GetVersion: Int64;
begin
  FLock.BeginRead;
  try
    Result := FVersion;
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderCandleSeries.GetRejected: Int64;
begin
  FLock.BeginRead;
  try
    Result := FRejected;
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderCandleSeries.GetMaxCandles: Integer;
begin
  FLock.BeginRead;
  try
    Result := FMaxCandles;
  finally
    FLock.EndRead;
  end;
end;

procedure TsgcTraderCandleSeries.SetMaxCandles(const Value: Integer);
begin
  if Value < 1 then
    raise EArgumentOutOfRangeException.Create('MaxCandles must be >= 1');
  FLock.BeginWrite;
  try
    FMaxCandles := Value;
    if FCount > FMaxCandles then
    begin
      DoTrim;
      Inc(FVersion);
    end;
  finally
    FLock.EndWrite;
  end;
end;

{ TsgcTraderCandleCache }

function DoEscapeName(const S: string): string;
var
  vBuilder: TStringBuilder;
  c: Char;
begin
  vBuilder := TStringBuilder.Create;
  try
    for c in S do
      if CharInSet(c, ['A' .. 'Z', 'a' .. 'z', '0' .. '9', '-', '.']) then
        vBuilder.Append(c)
      else
        vBuilder.Append('_').Append(IntToHex(Ord(c), 4));
    Result := vBuilder.ToString;
  finally
    vBuilder.Free;
  end;
end;

constructor TsgcTraderCandleCache.Create(const aBaseFolder: string;
aMaxCandles: Integer);
begin
  inherited Create;
  if aMaxCandles < 1 then
    raise EArgumentOutOfRangeException.Create('MaxCandles must be >= 1');
  FBaseFolder := IncludeTrailingPathDelimiter(aBaseFolder);
  FMaxCandles := aMaxCandles;
  FLock := TCriticalSection.Create;
  FJobs := TDictionary<string, TsgcTraderCandleCacheJob>.Create;
  FWake := TEvent.Create(nil, False, False, '');
end;

function TsgcTraderCandleCache.FileNameFor(const aBroker, aSymbol: string;
aInterval: TsgcTraderInterval): string;
begin
  // '_' escapes, '~' separates: both never appear unescaped in a part
  Result := FBaseFolder + DoEscapeName(aBroker) + '~' + DoEscapeName(aSymbol) +
    '~' + CIntervalFileTokens[aInterval] + CsgcTraderCandleCacheExt;
end;

function TsgcTraderCandleCache.Load(aSeries: TsgcTraderCandleSeries): Boolean;
var
  vFile: string;
  vStream: TFileStream;
  vHeader: TsgcTraderCandleCacheHeader;
  vRecords: TArray<TsgcTraderCandleCacheRecord>;
  vCandles: TArray<TsgcTraderCandle>;
  vValid: Boolean;
  i: Integer;
begin
  Result := False;
  vFile := FileNameFor(aSeries.Broker, aSeries.Symbol, aSeries.Interval);
  if not FileExists(vFile) then
    Exit;
  vValid := False;
  try
    vStream := TFileStream.Create(vFile, fmOpenRead or fmShareDenyWrite);
    try
      if vStream.Size >= SizeOf(vHeader) then
      begin
        vStream.ReadBuffer(vHeader, SizeOf(vHeader));
        vValid := (vHeader.Magic = CsgcTraderCandleCacheMagic) and
          (vHeader.Version = CsgcTraderCandleCacheVersion) and
          (vHeader.Interval = UInt32(Ord(aSeries.Interval))) and
          (vHeader.RecordSize = SizeOf(TsgcTraderCandleCacheRecord)) and
          (vHeader.Count >= 0) and
          (vStream.Size = SizeOf(vHeader) + Int64(vHeader.Count) *
          SizeOf(TsgcTraderCandleCacheRecord));
        if vValid and (vHeader.Count > 0) then
        begin
          SetLength(vRecords, vHeader.Count);
          vStream.ReadBuffer(vRecords[0], Int64(vHeader.Count) *
            SizeOf(TsgcTraderCandleCacheRecord));
        end;
      end;
    finally
      vStream.Free;
    end;
  except
    on EStreamError do
      Exit; // in use or unreadable: not proven corrupt, keep it
    on EOSError do
      Exit;
  end;
  if vValid then
  begin
    SetLength(vCandles, Length(vRecords));
    for i := 0 to High(vRecords) do
    begin
      if not sgcTraderIsAligned(vRecords[i].OpenTime, aSeries.Interval) or
        ((i > 0) and (vRecords[i].OpenTime <= vRecords[i - 1].OpenTime)) then
      begin
        vValid := False;
        Break;
      end;
      vCandles[i].OpenTime := vRecords[i].OpenTime;
      vCandles[i].Open := vRecords[i].Open;
      vCandles[i].High := vRecords[i].High;
      vCandles[i].Low := vRecords[i].Low;
      vCandles[i].Close := vRecords[i].Close;
      vCandles[i].Volume := vRecords[i].Volume;
      vCandles[i].Closed := True;
    end;
  end;
  if not vValid then
  begin
    sgcTraderLog.Info('Candles', 'cache file %s discarded (corrupt, ' +
      'truncated or another format)', [ExtractFileName(vFile)]);
    System.SysUtils.DeleteFile(vFile);
    Exit;
  end;
  aSeries.MergeHistory(vCandles);
  Result := True;
end;

function TsgcTraderCandleCache.DoWrite(const aBroker, aSymbol: string;
aInterval: TsgcTraderInterval;
const aCandles: TArray<TsgcTraderCandle>): Boolean;
var
  vFile, vTemp: string;
  vRecords: TArray<TsgcTraderCandleCacheRecord>;
  vHeader: TsgcTraderCandleCacheHeader;
  vStream: TFileStream;
  i, n, vFirst: Integer;
begin
  Result := False;
  // newest FMaxCandles closed candles
  n := 0;
  vFirst := Length(aCandles);
  for i := High(aCandles) downto 0 do
    if aCandles[i].Closed then
    begin
      if n = FMaxCandles then
        Break;
      Inc(n);
      vFirst := i;
    end;
  SetLength(vRecords, n);
  n := 0;
  for i := vFirst to High(aCandles) do
    if aCandles[i].Closed then
    begin
      vRecords[n].OpenTime := aCandles[i].OpenTime;
      vRecords[n].Open := aCandles[i].Open;
      vRecords[n].High := aCandles[i].High;
      vRecords[n].Low := aCandles[i].Low;
      vRecords[n].Close := aCandles[i].Close;
      vRecords[n].Volume := aCandles[i].Volume;
      Inc(n);
    end;
  vHeader.Magic := CsgcTraderCandleCacheMagic;
  vHeader.Version := CsgcTraderCandleCacheVersion;
  vHeader.Interval := Ord(aInterval);
  vHeader.RecordSize := SizeOf(TsgcTraderCandleCacheRecord);
  vHeader.Count := n;

  vFile := FileNameFor(aBroker, aSymbol, aInterval);
  vTemp := vFile + '.' + IntToStr(TThread.CurrentThread.ThreadID) + '.tmp';
  try
    if not ForceDirectories(FBaseFolder) then
      Exit;
    vStream := TFileStream.Create(vTemp, fmCreate);
    try
      vStream.WriteBuffer(vHeader, SizeOf(vHeader));
      if n > 0 then
        vStream.WriteBuffer(vRecords[0],
          Int64(n) * SizeOf(TsgcTraderCandleCacheRecord));
{$IFDEF MSWINDOWS}
      FlushFileBuffers(vStream.Handle);
{$ENDIF}
    finally
      vStream.Free;
    end;
{$IFDEF MSWINDOWS}
    Result := MoveFileEx(PChar(vTemp), PChar(vFile),
      MOVEFILE_REPLACE_EXISTING or MOVEFILE_WRITE_THROUGH);
{$ELSE}
    if FileExists(vFile) then
      System.SysUtils.DeleteFile(vFile);
    Result := RenameFile(vTemp, vFile);
{$ENDIF}
  except
    on EStreamError do
      Result := False;
    on EOSError do
      Result := False;
    on EInOutError do
      Result := False;
  end;
  if not Result and FileExists(vTemp) then
    System.SysUtils.DeleteFile(vTemp);
end;

function TsgcTraderCandleCache.Save(aSeries: TsgcTraderCandleSeries): Boolean;
begin
  Result := DoWrite(aSeries.Broker, aSeries.Symbol, aSeries.Interval,
    aSeries.CopyLast(MaxInt));
end;

destructor TsgcTraderCandleCache.Destroy;
begin
  if FWriter <> nil then
  begin
    Flush(CsgcTraderCandleCacheFlushMs);
    FLock.Enter;
    try
      FStopping := True;
    finally
      FLock.Leave;
    end;
    FWake.SetEvent;
    FWriter.WaitFor;
    FreeAndNil(FWriter);
  end;
  FreeAndNil(FJobs);
  FreeAndNil(FWake);
  FreeAndNil(FLock);
  inherited;
end;

procedure TsgcTraderCandleCache.SaveAsync(aSeries: TsgcTraderCandleSeries);
var
  vJob: TsgcTraderCandleCacheJob;
begin
  vJob.Broker := aSeries.Broker;
  vJob.Symbol := aSeries.Symbol;
  vJob.Interval := aSeries.Interval;
  // the live bar is never stored: one more than the bound is enough
  vJob.Candles := aSeries.CopyLast(FMaxCandles + 1);
  FLock.Enter;
  try
    if FStopping then
      Exit;
    FJobs.AddOrSetValue(FileNameFor(vJob.Broker, vJob.Symbol,
      vJob.Interval), vJob);
    if FWriter = nil then
    begin
      FWriter := TThread.CreateAnonymousThread(DoWriterLoop);
      FWriter.FreeOnTerminate := False;
      FWriter.Start;
    end;
  finally
    FLock.Leave;
  end;
  FWake.SetEvent;
end;

function TsgcTraderCandleCache.Flush(aTimeoutMs: Cardinal): Boolean;
var
  vDeadline: UInt64;
begin
  Result := False;
  vDeadline := TThread.GetTickCount64 + aTimeoutMs;
  while not Result do
  begin
    FLock.Enter;
    try
      Result := (FJobs.Count = 0) and not FBusy;
    finally
      FLock.Leave;
    end;
    if Result or (TThread.GetTickCount64 >= vDeadline) then
      Break;
    FWake.SetEvent;
    Sleep(2);
  end;
end;

procedure TsgcTraderCandleCache.DoWriterLoop;
var
  vJob: TsgcTraderCandleCacheJob;
  vKeys: TArray<string>;
  vHave: Boolean;
begin
  repeat
    FWake.WaitFor(INFINITE);
    repeat
      vHave := False;
      FLock.Enter;
      try
        vKeys := FJobs.Keys.ToArray;
        if Length(vKeys) > 0 then
        begin
          vJob := FJobs[vKeys[0]];
          FJobs.Remove(vKeys[0]);
          FBusy := True;
          vHave := True;
        end;
      finally
        FLock.Leave;
      end;
      if not vHave then
        Break;
      try
        if DoWrite(vJob.Broker, vJob.Symbol, vJob.Interval, vJob.Candles) then
          TInterlocked.Increment(FWritten)
        else
          sgcTraderLog.Info('Candles', 'cache write of %s failed',
            [ExtractFileName(FileNameFor(vJob.Broker, vJob.Symbol,
            vJob.Interval))]);
      except
        on E: Exception do
          sgcTraderLog.Info('Candles', 'cache write: %s', [E.Message]);
      end;
      FLock.Enter;
      try
        FBusy := False;
      finally
        FLock.Leave;
      end;
    until False;
  until FStopping;
end;

function TsgcTraderCandleCache.GetWritten: Int64;
begin
  Result := TInterlocked.Read(FWritten);
end;

function sgcTraderCandleGapCount(aNewestOpenTime, aNowMs: Int64;
aInterval: TsgcTraderInterval; aWindow: Integer): Integer;
var
  vOpen, vMs: Int64;
begin
  vOpen := sgcTraderOpenTimeFor(aNowMs, aInterval);
  vMs := CIntervalMs[aInterval];
  if vOpen <= aNewestOpenTime then
    Result := 1
  else if vMs > 0 then
  begin
    if (vOpen - aNewestOpenTime) div vMs >= aWindow then
      Exit(0);
    Result := Integer((vOpen - aNewestOpenTime) div vMs) + 1;
  end
  else
  begin
    // calendar month
    Result := 1;
    while aNewestOpenTime < vOpen do
    begin
      aNewestOpenTime := sgcTraderNextOpenTime(aNewestOpenTime, aInterval);
      Inc(Result);
      if Result > aWindow then
        Exit(0);
    end;
  end;
  if Result > aWindow then
    Exit(0);
  if (Result < 2) and (aWindow >= 2) then
    Result := 2;
end;

end.
