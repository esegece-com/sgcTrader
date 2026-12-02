{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_FrameTick_Logic;

{$I sgcVer.inc}
// The scheduling decisions of the UI frame clock (sgcTrader_UI_FrameTick)
// without VCL, so the QA harness tests them.
// Regular frames fire at a fixed period and tick every panel, except a
// latency sensitive panel that a woken frame ticked in the last period
// (sgcTraderFrameRegularSkips). When the hub
// publishes a book, trades or candles snapshot it sets its PublishSignal and
// the clock fires a woken frame that ticks the latency sensitive panels only:
// at once when CS_FRAME_WAKE_MIN_MS passed since the last frame, otherwise at
// the last frame plus that minimum, and every signal in between coalesces
// into that one frame. A flood of publishes adds at most about
// 1000 / CS_FRAME_WAKE_MIN_MS woken frames per second (126 at 8 ms, the
// slack included) to the regular Hz. TsgcTraderFrameWaiter waits on the stop
// event, the period timer and the wake signal.

interface

uses
  Winapi.Windows, System.SysUtils;

const
  // the shortest time from a frame to a woken frame (ms); tune it here
  CS_FRAME_WAKE_MIN_MS = 8;
  // a deadline closer than this counts as reached (timer granularity, ms)
  CS_FRAME_CLOCK_SLACK_MS = 0.1;

type
  TsgcTraderFrameKind = (tfkNone, tfkRegular, tfkWake);

  TsgcTraderFrameWait = (tfwTimer, tfwStop, tfwWake, tfwFailed);

  // what the frame thread does next; all times are monotonic milliseconds
  TsgcTraderFrameClock = class
  private
    FPeriodMs: Double;
    FMinMs: Double;
    FNextMs: Double;
    FLastMs: Double;
    FWakeDue: Boolean;
    FRegularCarriesWake: Boolean;
    procedure SetPeriodMs(const Value: Double);
  public
    // the first regular frame is due one period after aNowMs; a signal right
    // away fires at once
    constructor Create(aNowMs, aPeriodMs, aMinMs: Double);
    // the hub published: a woken frame is due at the later of now and the
    // last frame plus MinMs
    procedure Signal;
    // the frame that fires at aNowMs (tfkNone while none is due); a regular
    // frame also serves a pending wake
    function Due(aNowMs: Double): TsgcTraderFrameKind;
    // the woken frame could not be delivered (the UI thread is running a
    // frame that may have read its panels already): retry at aNowMs + MinMs
    procedure Defer(aNowMs: Double);
    // the time to wait before the next decision, 0 when a frame is due
    function WaitMs(aNowMs: Double): Double;
    // a new period applies from the next regular deadline on
    property PeriodMs: Double read FPeriodMs write SetPeriodMs;
    property MinMs: Double read FMinMs;
    property NextMs: Double read FNextMs;
    property LastMs: Double read FLastMs;
    property WakeDue: Boolean read FWakeDue;
    // the last regular frame of Due served a pending wake: that frame carries
    // the wake (sgcTraderFrameRegularSkips)
    property RegularCarriesWake: Boolean read FRegularCarriesWake;
  end;

  // the wait of the frame thread on a high resolution waitable timer
  // (CREATE_WAITABLE_TIMER_HIGH_RESOLUTION, Windows 10 1803+; else a classic
  // waitable timer with timeBeginPeriod(1))
  TsgcTraderFrameWaiter = class
  private
    FTimer: THandle;
    FHighRes: Boolean;
  public
    constructor Create;
    destructor Destroy; override;
    // False when no timer could be created
    function Ready: Boolean;
    // waits aWaitMs at most for aStop or aWake (0 means none); aStop wins
    // when both are set; tfwTimer when the time passed
    function Wait(aWaitMs: Double; aStop, aWake: THandle): TsgcTraderFrameWait;
    property HighRes: Boolean read FHighRes;
  end;

  // monotonic milliseconds with fractions (QueryPerformanceCounter)
function sgcTraderFrameNowMs: Double;

// the regular frame at aNowMs skips a panel on screen when it is latency
// sensitive and a woken frame ticked it after the previous regular frame
// (aLastRegularMs) and less than one period (aPeriodMs) ago: it gets its
// data from the woken frames. A regular frame that carries a wake
// (aCarriesWake: a woken frame merged into it, or a wake came while it was
// queued) never skips: no woken frame read the data of that wake. Every other
// panel ticks as before, and the skip never lets a panel on screen wait
// aStarveMs or more for its next tick.
function sgcTraderFrameRegularSkips(aLatencySensitive, aCarriesWake: Boolean;
  aLastTickMs, aLastRegularMs, aNowMs, aPeriodMs, aStarveMs: Int64): Boolean;

implementation

uses
  Winapi.MMSystem;

const
  CS_CREATE_WAITABLE_TIMER_HIGH_RESOLUTION = $00000002;
  CS_TIMER_ALL_ACCESS = $001F0003;

function DoCreateWaitableTimerExW(lpTimerAttributes: PSecurityAttributes;
  lpTimerName: PWideChar; dwFlags, dwDesiredAccess: DWORD): THandle; stdcall;
  external kernel32 name 'CreateWaitableTimerExW';

var
  GFrameFrequency: Int64 = 0;

function sgcTraderFrameNowMs: Double;
var
  vCount: Int64;
begin
  QueryPerformanceCounter(vCount);
  Result := vCount * 1000.0 / GFrameFrequency;
end;

function sgcTraderFrameRegularSkips(aLatencySensitive, aCarriesWake: Boolean;
  aLastTickMs, aLastRegularMs, aNowMs, aPeriodMs, aStarveMs: Int64): Boolean;
var
  vAgeMs: Int64;
begin
  vAgeMs := aNowMs - aLastTickMs;
  // a tick after the previous regular frame came from a woken frame; the
  // next regular frame, one period later, must still come before the starve
  // limit; a regular frame carrying a wake reads its data, it never skips
  Result := aLatencySensitive and not aCarriesWake and
    (aLastTickMs > aLastRegularMs) and (vAgeMs >= 0) and (vAgeMs < aPeriodMs)
    and (vAgeMs + aPeriodMs <= aStarveMs);
end;

{ TsgcTraderFrameClock }

constructor TsgcTraderFrameClock.Create(aNowMs, aPeriodMs, aMinMs: Double);
begin
  inherited Create;
  FPeriodMs := 1000.0 / 30;
  SetPeriodMs(aPeriodMs);
  FMinMs := aMinMs;
  if FMinMs < 0 then
    FMinMs := 0;
  FNextMs := aNowMs + FPeriodMs;
  FLastMs := aNowMs - FMinMs;
end;

procedure TsgcTraderFrameClock.SetPeriodMs(const Value: Double);
begin
  if Value > 0 then
    FPeriodMs := Value;
end;

procedure TsgcTraderFrameClock.Signal;
begin
  FWakeDue := True;
end;

function TsgcTraderFrameClock.Due(aNowMs: Double): TsgcTraderFrameKind;
begin
  Result := tfkNone;
  if aNowMs + CS_FRAME_CLOCK_SLACK_MS >= FNextMs then
  begin
    Result := tfkRegular;
    FRegularCarriesWake := FWakeDue;
    FWakeDue := False;
    FLastMs := aNowMs;
    FNextMs := FNextMs + FPeriodMs;
    // late by more than a frame (a stall): the schedule restarts from here,
    // never a burst of frames
    if FNextMs < aNowMs + CS_FRAME_CLOCK_SLACK_MS then
      FNextMs := aNowMs + FPeriodMs;
  end
  else if FWakeDue and (aNowMs + CS_FRAME_CLOCK_SLACK_MS >= FLastMs + FMinMs)
  then
  begin
    Result := tfkWake;
    FWakeDue := False;
    FLastMs := aNowMs;
  end;
end;

procedure TsgcTraderFrameClock.Defer(aNowMs: Double);
begin
  FWakeDue := True;
  FLastMs := aNowMs;
end;

function TsgcTraderFrameClock.WaitMs(aNowMs: Double): Double;
var
  vAt: Double;
begin
  vAt := FNextMs;
  if FWakeDue and (FLastMs + FMinMs < vAt) then
    vAt := FLastMs + FMinMs;
  Result := vAt - aNowMs;
  // the same slack as Due: a wait of 0 always finds a frame due
  if Result < CS_FRAME_CLOCK_SLACK_MS then
    Result := 0;
end;

{ TsgcTraderFrameWaiter }

constructor TsgcTraderFrameWaiter.Create;
begin
  inherited Create;
  FHighRes := True;
  FTimer := DoCreateWaitableTimerExW(nil, nil,
    CS_CREATE_WAITABLE_TIMER_HIGH_RESOLUTION, CS_TIMER_ALL_ACCESS);
  if FTimer = 0 then
  begin
    FHighRes := False;
    FTimer := CreateWaitableTimer(nil, False, nil);
    if FTimer <> 0 then
      timeBeginPeriod(1);
  end;
end;

destructor TsgcTraderFrameWaiter.Destroy;
begin
  if FTimer <> 0 then
  begin
    CloseHandle(FTimer);
    if not FHighRes then
      timeEndPeriod(1);
  end;
  inherited;
end;

function TsgcTraderFrameWaiter.Ready: Boolean;
begin
  Result := FTimer <> 0;
end;

function TsgcTraderFrameWaiter.Wait(aWaitMs: Double; aStop, aWake: THandle)
  : TsgcTraderFrameWait;
var
  vHandles: array [0 .. 2] of THandle;
  vCount, vWakeIndex, vTimeout, vResult, vIndex: DWORD;
  vDue: Int64;
begin
  Result := tfwFailed;
  vHandles[0] := aStop;
  vCount := 1;
  vWakeIndex := MAXDWORD;
  vTimeout := 0;
  if aWaitMs > 0 then
  begin
    if FTimer = 0 then
      Exit;
    // relative due time in 100 ns units
    vDue := -Round(aWaitMs * 10000);
    if vDue = 0 then
      vDue := -1;
    if not SetWaitableTimer(FTimer, vDue, 0, nil, nil, False) then
      Exit;
    vHandles[vCount] := FTimer;
    Inc(vCount);
    vTimeout := INFINITE;
  end;
  if aWake <> 0 then
  begin
    vWakeIndex := vCount;
    vHandles[vCount] := aWake;
    Inc(vCount);
  end;
  vResult := WaitForMultipleObjects(vCount, @vHandles[0], False, vTimeout);
  if vResult = WAIT_TIMEOUT then
    Result := tfwTimer
  else if vResult < WAIT_OBJECT_0 + vCount then
  begin
    vIndex := vResult - WAIT_OBJECT_0;
    if vIndex = 0 then
      Result := tfwStop
    else if vIndex = vWakeIndex then
      Result := tfwWake
    else
      Result := tfwTimer;
  end;
end;

initialization

if not QueryPerformanceFrequency(GFrameFrequency) or (GFrameFrequency <= 0) then
  GFrameFrequency := 1000;

end.
