{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Clock;

{$I sgcVer.inc}

interface

uses
  System.SysUtils, System.SyncObjs;

type
  { Local time source: Int64 milliseconds UTC epoch. It is called from any
    thread, also while the caller holds its own internal lock, so it must be
    thread safe, fast, and must not call back into the object that uses it. }
  TsgcTraderTimeSource = TFunc<Int64>;

  { Server clock estimate for one broker.

    The worker that runs a server time request stamps the local send and
    receive times with LocalNow and passes them, together with the server
    time from the response, to AddSample. The offset of one sample is
    ServerMs - (SendMs + RecvMs) / 2. The last MaxSamples accepted samples
    are kept and the one with the smallest round trip (the newest one on a
    tie) gives Offset and RoundTrip. A sample whose round trip is negative or
    above MaxRoundTripMs is rejected.

    Drift is True when |Offset| exceeds DriftThresholdMs, so the UI can warn
    that signed requests may be refused (recvWindow).

    Thread safety: every method and property may be called from any thread.
    The configuration properties are normally set once, right after Create. }
  TsgcTraderClock = class
  private
    FLock: TCriticalSection;
    FTimeSource: TsgcTraderTimeSource;
    FOffsets: TArray<Int64>;
    FRoundTrips: TArray<Int64>;
    FHasSync: Boolean;
    FOffset: Int64;
    FRoundTrip: Int64;
    FMaxSamples: Integer;
    FMaxRoundTripMs: Integer;
    FDriftThresholdMs: Integer;
    procedure DoTrim(aMax: Integer);
    procedure DoSelect;
    function GetDrift: Boolean;
    function GetDriftThresholdMs: Integer;
    function GetHasSync: Boolean;
    function GetMaxRoundTripMs: Integer;
    function GetMaxSamples: Integer;
    function GetOffset: Int64;
    function GetRoundTrip: Int64;
    procedure SetDriftThresholdMs(const aValue: Integer);
    procedure SetMaxRoundTripMs(const aValue: Integer);
    procedure SetMaxSamples(const aValue: Integer);
  public
    { aTimeSource nil uses sgcTraderUtcNowMs }
    constructor Create(const aTimeSource: TsgcTraderTimeSource = nil);
    destructor Destroy; override;
    { local time from the time source, use it to stamp send and receive }
    function LocalNow: Int64;
    { returns False when the sample is rejected (round trip negative or above
      MaxRoundTripMs); a rejected sample leaves the estimate unchanged }
    function AddSample(aLocalSendMs, aServerMs, aLocalRecvMs: Int64): Boolean;
    { LocalNow + Offset }
    function ServerNow: Int64;
    function LocalToServer(aLocalMs: Int64): Int64;
    function ServerToLocal(aServerMs: Int64): Int64;
    { server minus local in ms; 0 while HasSync is False }
    property Offset: Int64 read GetOffset;
    { round trip of the selected sample in ms; 0 while HasSync is False }
    property RoundTrip: Int64 read GetRoundTrip;
    property HasSync: Boolean read GetHasSync;
    property Drift: Boolean read GetDrift;
    { default 8, must be at least 1; lowering it drops the oldest samples }
    property MaxSamples: Integer read GetMaxSamples write SetMaxSamples;
    { default 5000; applies to the samples added afterwards }
    property MaxRoundTripMs: Integer read GetMaxRoundTripMs
      write SetMaxRoundTripMs;
    { default 1000 }
    property DriftThresholdMs: Integer read GetDriftThresholdMs
      write SetDriftThresholdMs;
  end;

  { Default time source: UTC ms epoch from GetSystemTimePreciseAsFileTime,
    never decreasing across calls (thread safe). When the system clock is
    stepped back, the result holds its last value and then advances at half
    speed until it meets the system clock again, so it never jumps back and
    never freezes. Requires Windows 8 or later. }
function sgcTraderUtcNowMs: Int64;
{ Monotonic milliseconds, QueryPerformanceCounter * 1000 div its
  frequency: the same value as sgcTraderNowMs of the app frame tick, never
  jumps with the wall clock, any thread. The clock of the receive stamps
  (TsgcTraderBroker.TakeRecvStamp, RecvStampMs of the hub snapshots). }
function sgcTraderMonoMs: Int64;

implementation

uses
  Winapi.Windows, System.Math;

const
  CS_DEFAULT_MAX_SAMPLES = 8;
  CS_DEFAULT_MAX_ROUND_TRIP_MS = 5000;
  CS_DEFAULT_DRIFT_THRESHOLD_MS = 1000;
  CS_FILETIME_UNIX_EPOCH_MS = Int64(11644473600000);

procedure GetSystemTimePreciseAsFileTime(out lpSystemTimeAsFileTime: TFileTime);
  stdcall; external kernel32 name 'GetSystemTimePreciseAsFileTime';

var
  GUtcLock: TRTLCriticalSection;
  GUtcLast: Int64;
  GUtcStepRaw: Int64;
  GUtcStepBias: Int64;
  GMonoFrequency: Int64;

function sgcTraderMonoMs: Int64;
var
  vCount: Int64;
begin
  QueryPerformanceCounter(vCount);
  Result := vCount * 1000 div GMonoFrequency;
end;

function sgcTraderUtcNowMs: Int64;
var
  vFileTime: TFileTime;
  vTicks: UInt64;
  vRaw, vBias: Int64;
begin
  GetSystemTimePreciseAsFileTime(vFileTime);
  vTicks := (UInt64(vFileTime.dwHighDateTime) shl 32) or
    UInt64(vFileTime.dwLowDateTime);
  vRaw := Int64(vTicks div 10000) - CS_FILETIME_UNIX_EPOCH_MS;
  EnterCriticalSection(GUtcLock);
  try
    vBias := 0;
    if GUtcStepBias > 0 then
      vBias := Max(Int64(0), GUtcStepBias - (vRaw - GUtcStepRaw) div 2);
    Result := vRaw + vBias;
    if Result < GUtcLast then
    begin
      // the system clock went back: hold the last value and slew from here
      GUtcStepBias := GUtcLast - vRaw;
      GUtcStepRaw := vRaw;
      Result := GUtcLast;
    end;
    GUtcLast := Result;
  finally
    LeaveCriticalSection(GUtcLock);
  end;
end;

constructor TsgcTraderClock.Create(const aTimeSource: TsgcTraderTimeSource);
begin
  inherited Create;
  FLock := TCriticalSection.Create;
  if Assigned(aTimeSource) then
    FTimeSource := aTimeSource
  else
    FTimeSource := function: Int64 begin Result := sgcTraderUtcNowMs;
end;
FMaxSamples := CS_DEFAULT_MAX_SAMPLES;
FMaxRoundTripMs := CS_DEFAULT_MAX_ROUND_TRIP_MS;
FDriftThresholdMs := CS_DEFAULT_DRIFT_THRESHOLD_MS;
end;

destructor TsgcTraderClock.Destroy;
begin
  FLock.Free;
  inherited;
end;

procedure TsgcTraderClock.DoTrim(aMax: Integer);
var
  vExtra: Integer;
begin
  vExtra := Length(FOffsets) - aMax;
  if vExtra > 0 then
  begin
    Delete(FOffsets, 0, vExtra);
    Delete(FRoundTrips, 0, vExtra);
  end;
end;

procedure TsgcTraderClock.DoSelect;
var
  i, vBest: Integer;
begin
  vBest := -1;
  for i := 0 to Length(FRoundTrips) - 1 do
    if (vBest < 0) or (FRoundTrips[i] <= FRoundTrips[vBest]) then
      vBest := i;
  FHasSync := vBest >= 0;
  if FHasSync then
  begin
    FOffset := FOffsets[vBest];
    FRoundTrip := FRoundTrips[vBest];
  end
  else
  begin
    FOffset := 0;
    FRoundTrip := 0;
  end;
end;

function TsgcTraderClock.LocalNow: Int64;
begin
  Result := FTimeSource();
end;

function TsgcTraderClock.AddSample(aLocalSendMs, aServerMs,
  aLocalRecvMs: Int64): Boolean;
var
  vRoundTrip: Int64;
begin
  vRoundTrip := aLocalRecvMs - aLocalSendMs;
  FLock.Enter;
  try
    Result := (vRoundTrip >= 0) and (vRoundTrip <= FMaxRoundTripMs);
    if Result then
    begin
      DoTrim(FMaxSamples - 1);
      FOffsets := FOffsets + [aServerMs - (aLocalSendMs + vRoundTrip div 2)];
      FRoundTrips := FRoundTrips + [vRoundTrip];
      DoSelect;
    end;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderClock.ServerNow: Int64;
begin
  Result := LocalToServer(LocalNow);
end;

function TsgcTraderClock.LocalToServer(aLocalMs: Int64): Int64;
begin
  Result := aLocalMs + GetOffset;
end;

function TsgcTraderClock.ServerToLocal(aServerMs: Int64): Int64;
begin
  Result := aServerMs - GetOffset;
end;

function TsgcTraderClock.GetDrift: Boolean;
begin
  FLock.Enter;
  try
    Result := FHasSync and (Abs(FOffset) > FDriftThresholdMs);
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderClock.GetDriftThresholdMs: Integer;
begin
  FLock.Enter;
  try
    Result := FDriftThresholdMs;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderClock.GetHasSync: Boolean;
begin
  FLock.Enter;
  try
    Result := FHasSync;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderClock.GetMaxRoundTripMs: Integer;
begin
  FLock.Enter;
  try
    Result := FMaxRoundTripMs;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderClock.GetMaxSamples: Integer;
begin
  FLock.Enter;
  try
    Result := FMaxSamples;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderClock.GetOffset: Int64;
begin
  FLock.Enter;
  try
    Result := FOffset;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderClock.GetRoundTrip: Int64;
begin
  FLock.Enter;
  try
    Result := FRoundTrip;
  finally
    FLock.Leave;
  end;
end;

procedure TsgcTraderClock.SetDriftThresholdMs(const aValue: Integer);
begin
  if aValue < 0 then
    raise EArgumentOutOfRangeException.Create
      ('DriftThresholdMs must not be negative');
  FLock.Enter;
  try
    FDriftThresholdMs := aValue;
  finally
    FLock.Leave;
  end;
end;

procedure TsgcTraderClock.SetMaxRoundTripMs(const aValue: Integer);
begin
  if aValue < 0 then
    raise EArgumentOutOfRangeException.Create
      ('MaxRoundTripMs must not be negative');
  FLock.Enter;
  try
    FMaxRoundTripMs := aValue;
  finally
    FLock.Leave;
  end;
end;

procedure TsgcTraderClock.SetMaxSamples(const aValue: Integer);
begin
  if aValue < 1 then
    raise EArgumentOutOfRangeException.Create('MaxSamples must be at least 1');
  FLock.Enter;
  try
    FMaxSamples := aValue;
    DoTrim(aValue);
    DoSelect;
  finally
    FLock.Leave;
  end;
end;

initialization

InitializeCriticalSection(GUtcLock);
if not QueryPerformanceFrequency(GMonoFrequency) or (GMonoFrequency <= 0) then
  GMonoFrequency := 1000;

finalization

DeleteCriticalSection(GUtcLock);

end.
