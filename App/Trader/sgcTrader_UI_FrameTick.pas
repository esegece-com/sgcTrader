{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_FrameTick;

{$I sgcVer.inc}
// The UI frame tick: one clock that calls FrameTick on every registered panel
// at Hz (30 or 60) frames per second on the UI thread.
// A VCL TTimer is starved when charts saturate the UI thread (WM_TIMER is
// only generated when the queue is empty), so a worker thread waits on a
// high resolution waitable timer (TsgcTraderFrameWaiter of
// sgcTrader_UI_FrameTick_Logic) paced against a running deadline, and posts
// one message to a utility window of the UI thread. Never more than one
// message is pending: a frame the UI thread could not take in time is
// skipped, never queued: the next frame may be posted only once the UI thread
// has finished the current one.
// Wake on publish: the thread also waits on the PublishSignal of the hub of
// the panels (a duplicate of its handle), set when the hub publishes a book,
// trades or candles snapshot. Then a woken frame fires at once, or at the
// last frame plus CS_FRAME_WAKE_MIN_MS (TsgcTraderFrameClock), and ticks the
// latency sensitive panels only; the regular frames keep their period, tick
// every panel and run OnTick, except a latency sensitive panel that a woken
// frame ticked since the previous regular frame and less than one period
// ago (sgcTraderFrameRegularSkips): it gets its data from the woken frames.
// A woken frame still in the queue when a regular one is due becomes a
// regular one, a wake while a regular frame is queued joins it, and a regular
// frame serves a wake still pending in the clock: such a regular frame
// carries a wake and skips no panel, so the new data is read in that frame,
// not one period later.
// Scheduling of a regular frame: a panel off screen skips it (no reads, no
// paints) and drops its market data after a grace period; the latency
// sensitive panels (book, trades, chart, order entry) and a panel shown again
// tick first, the others round robin while the frame budget lasts, and a
// panel on screen ticks at least every CS_FRAME_STARVE_MS. What a panel
// invalidated in its tick is painted right after it, ahead of the queued
// messages.

interface

uses
  Winapi.Windows, Winapi.Messages, System.SysUtils, System.Classes,
  System.Generics.Collections,
  // sgc
  sgcTrader_UI_Panel;

type
  TsgcTraderFrameTickEvent = procedure(Sender: TObject; aNowMs: Int64)
    of object;

  TsgcTraderUIFrameTick = class;

  TsgcTraderUIFrameTickThread = class(TThread)
  private
    FOwner: TsgcTraderUIFrameTick;
    FStop: THandle;
  protected
    procedure Execute; override;
  public
    constructor Create(aOwner: TsgcTraderUIFrameTick);
    destructor Destroy; override;
    procedure Shutdown;
  end;

  TsgcTraderUIFrameTick = class
  private
    FWindow: HWND;
    FThread: TsgcTraderUIFrameTickThread;
    FPending: Integer;
    FCarriesWake: Integer;
    FHz: Integer;
    FPanels: TList<TsgcTraderPanel>;
    FTickCount: Int64;
    FWakeCount: Int64;
    FWakeSignal: THandle;
    FInTick: Boolean;
    FNext: Integer;
    FLastRegularMs: Int64;
    FState: TArray<Byte>;
    FOnTick: TsgcTraderFrameTickEvent;
    procedure SetHz(const Value: Integer);
    procedure DoWndProc(var aMessage: TMessage);
    procedure DoAttachWake(aHandle: THandle);
    function DoPostFrame(aRegular, aCarriesWake: Boolean): Boolean;
    procedure DoTick(aRegular, aCarriesWake: Boolean);
    procedure DoTickRegular(aNowMs: Int64; aCarriesWake: Boolean);
    procedure DoTickWoken(aNowMs: Int64);
    procedure DoTickPanel(aPanel: TsgcTraderPanel; aNowMs: Int64);
  public
    constructor Create;
    destructor Destroy; override;
    procedure Start;
    procedure Stop;
    procedure Add(aPanel: TsgcTraderPanel);
    procedure Remove(aPanel: TsgcTraderPanel);
    { 30 or 60; any other value selects 30 }
    property Hz: Integer read FHz write SetHz;
    { regular frames delivered since Create }
    property TickCount: Int64 read FTickCount;
    { woken frames (hub publish, latency sensitive panels only) since Create }
    property WakeCount: Int64 read FWakeCount;
    { after the panels, once per regular frame }
    property OnTick: TsgcTraderFrameTickEvent read FOnTick write FOnTick;
  end;

  { monotonic milliseconds (QueryPerformanceCounter) }
function sgcTraderNowMs: Int64;

implementation

uses
  System.SyncObjs,
  // sgc
  sgcTrader_Hub, sgcTrader_UI_FrameTick_Logic;

const
  CS_WM_FRAME_TICK = WM_APP + 1;
  // the UI thread time of one frame after which the panels that are not
  // latency sensitive wait for a later frame
  CS_FRAME_BUDGET_MS = 8;
  // a panel on screen ticks at least this often, whatever the budget
  CS_FRAME_STARVE_MS = 250;
  // the state of a panel in the current frame
  CS_FRAME_OFF = 0;
  CS_FRAME_DUE = 1;
  CS_FRAME_DONE = 2;
  // FPending: no frame message, a woken or a regular frame in the queue, a
  // frame running on the UI thread
  CS_PENDING_NONE = 0;
  CS_PENDING_WAKE = 1;
  CS_PENDING_REGULAR = 2;
  CS_PENDING_RUNNING = 3;

var
  GFrequency: Int64 = 0;

function sgcTraderNowMs: Int64;
var
  vCount: Int64;
begin
  QueryPerformanceCounter(vCount);
  Result := vCount * 1000 div GFrequency;
end;

{ TsgcTraderUIFrameTickThread }

constructor TsgcTraderUIFrameTickThread.Create(aOwner: TsgcTraderUIFrameTick);
begin
  FOwner := aOwner;
  FStop := CreateEvent(nil, True, False, nil);
  inherited Create(True);
  FreeOnTerminate := False;
  Priority := tpHigher;
end;

destructor TsgcTraderUIFrameTickThread.Destroy;
begin
  inherited;
  if FStop <> 0 then
    CloseHandle(FStop);
end;

procedure TsgcTraderUIFrameTickThread.Shutdown;
begin
  Terminate;
  SetEvent(FStop);
  WaitFor;
end;

procedure TsgcTraderUIFrameTickThread.Execute;
var
  oWaiter: TsgcTraderFrameWaiter;
  oClock: TsgcTraderFrameClock;
begin
  oWaiter := TsgcTraderFrameWaiter.Create;
  try
    if not oWaiter.Ready then
      Exit;
    oClock := TsgcTraderFrameClock.Create(sgcTraderFrameNowMs,
      1000.0 / FOwner.FHz, CS_FRAME_WAKE_MIN_MS);
    try
      while not Terminated do
      begin
        oClock.PeriodMs := 1000.0 / FOwner.FHz;
        // the wake signal is read every round: a panel with a hub may be
        // added after Start
        case oWaiter.Wait(oClock.WaitMs(sgcTraderFrameNowMs), FStop,
          FOwner.FWakeSignal) of
          tfwStop, tfwFailed:
            Break;
          tfwWake:
            oClock.Signal;
        end;
        if Terminated then
          Break;
        case oClock.Due(sgcTraderFrameNowMs) of
          tfkRegular:
            FOwner.DoPostFrame(True, oClock.RegularCarriesWake);
          tfkWake:
            if not FOwner.DoPostFrame(False, False) then
              oClock.Defer(sgcTraderFrameNowMs);
        end;
      end;
    finally
      oClock.Free;
    end;
  finally
    oWaiter.Free;
  end;
end;

{ TsgcTraderUIFrameTick }

constructor TsgcTraderUIFrameTick.Create;
begin
  inherited Create;
  FHz := 30;
  FPanels := TList<TsgcTraderPanel>.Create;
  FWindow := System.Classes.AllocateHWnd(DoWndProc);
end;

destructor TsgcTraderUIFrameTick.Destroy;
begin
  Stop;
  System.Classes.DeallocateHWnd(FWindow);
  FPanels.Free;
  if FWakeSignal <> 0 then
    CloseHandle(FWakeSignal);
  inherited;
end;

procedure TsgcTraderUIFrameTick.SetHz(const Value: Integer);
begin
  if Value = 60 then
    FHz := 60
  else
    FHz := 30;
end;

procedure TsgcTraderUIFrameTick.Start;
begin
  if FThread <> nil then
    Exit;
  AtomicExchange(FPending, CS_PENDING_NONE);
  FThread := TsgcTraderUIFrameTickThread.Create(Self);
  FThread.Start;
end;

procedure TsgcTraderUIFrameTick.Stop;
begin
  if FThread = nil then
    Exit;
  FThread.Shutdown;
  FreeAndNil(FThread);
end;

procedure TsgcTraderUIFrameTick.Add(aPanel: TsgcTraderPanel);
begin
  if (aPanel <> nil) and not FPanels.Contains(aPanel) then
  begin
    FPanels.Add(aPanel);
    if (FWakeSignal = 0) and (aPanel.Hub <> nil) then
      DoAttachWake(aPanel.Hub.PublishSignal.Handle);
  end;
end;

procedure TsgcTraderUIFrameTick.Remove(aPanel: TsgcTraderPanel);
begin
  FPanels.Remove(aPanel);
end;

procedure TsgcTraderUIFrameTick.DoAttachWake(aHandle: THandle);
var
  vHandle: THandle;
begin
  // a duplicate keeps the event alive whatever is freed first, the hub or
  // this clock; closed in Destroy, after the thread stopped
  vHandle := 0;
  if DuplicateHandle(GetCurrentProcess, aHandle, GetCurrentProcess, @vHandle, 0,
    False, DUPLICATE_SAME_ACCESS) then
    FWakeSignal := vHandle;
end;

function TsgcTraderUIFrameTick.DoPostFrame(aRegular, aCarriesWake
  : Boolean): Boolean;
var
  vState: Integer;
begin
  // False only when the frame was not delivered: a frame is running on the
  // UI thread (a regular frame is skipped, a woken one is retried) or the
  // post failed
  Result := True;
  // a regular frame that serves a wake pending in the clock carries it: the
  // flag is set before the frame is queued, so the UI thread reads it; when
  // the frame is skipped the flag stays for the next frame
  if aRegular and aCarriesWake then
    AtomicExchange(FCarriesWake, 1);
  if aRegular then
    vState := AtomicCmpExchange(FPending, CS_PENDING_REGULAR, CS_PENDING_NONE)
  else
    vState := AtomicCmpExchange(FPending, CS_PENDING_WAKE, CS_PENDING_NONE);
  if vState = CS_PENDING_NONE then
  begin
    if not PostMessage(FWindow, CS_WM_FRAME_TICK, 0, 0) then
    begin
      AtomicExchange(FPending, CS_PENDING_NONE);
      Result := False;
    end;
  end
  // a woken frame still in the queue becomes a regular one that carries the
  // wake. The flag is set before the frame turns regular, so the UI thread
  // reads it when it takes the frame; when the UI thread took the woken frame
  // first, that frame read the data and the flag is cleared
  else if vState = CS_PENDING_WAKE then
  begin
    if aRegular then
    begin
      AtomicExchange(FCarriesWake, 1);
      if AtomicCmpExchange(FPending, CS_PENDING_REGULAR, CS_PENDING_WAKE) <> CS_PENDING_WAKE
      then
        if not aCarriesWake then
          AtomicExchange(FCarriesWake, 0);
    end;
  end
  // a wake while a regular frame is queued: that frame carries it and ticks
  // the latency sensitive panels. When the UI thread took the frame before the
  // flag was set, the wake is retried as during a running frame
  else if vState = CS_PENDING_REGULAR then
  begin
    if not aRegular then
    begin
      AtomicExchange(FCarriesWake, 1);
      if AtomicCmpExchange(FPending, CS_PENDING_REGULAR, CS_PENDING_REGULAR) <> CS_PENDING_REGULAR
      then
        Result := False;
    end;
  end
  else if vState = CS_PENDING_RUNNING then
    Result := False;
end;

procedure TsgcTraderUIFrameTick.DoWndProc(var aMessage: TMessage);
var
  vRegular, vCarriesWake: Boolean;
begin
  if aMessage.Msg = CS_WM_FRAME_TICK then
  begin
    // the kind of the frame is fixed now: from here on nothing is posted
    // until this frame ends, so the wake flag read after it is final
    vRegular := AtomicExchange(FPending, CS_PENDING_RUNNING) <> CS_PENDING_WAKE;
    vCarriesWake := AtomicExchange(FCarriesWake, 0) <> 0;
    try
      // a frame posted before Stop is dropped
      if FThread <> nil then
        DoTick(vRegular, vCarriesWake);
    finally
      // the next frame may be posted from now on: a frame due while this one
      // ran is skipped, frames never queue back to back behind a long one
      AtomicExchange(FPending, CS_PENDING_NONE);
    end;
  end
  else
    aMessage.Result := DefWindowProc(FWindow, aMessage.Msg, aMessage.WParam,
      aMessage.LParam);
end;

procedure TsgcTraderUIFrameTick.DoTickPanel(aPanel: TsgcTraderPanel;
  aNowMs: Int64);
begin
  aPanel.LastTickMs := aNowMs;
  // the AllocateHWnd window procedure has no exception frame: an exception
  // of one panel goes to Application.OnException here, the other panels and
  // OnTick still run
  try
    aPanel.FrameTick(aNowMs);
    // what the tick invalidated is painted now, in this frame, instead of
    // waiting as a WM_PAINT behind the queued messages
    if aPanel.HandleAllocated then
      RedrawWindow(aPanel.Handle, nil, 0, RDW_UPDATENOW or RDW_ALLCHILDREN);
  except
    if Assigned(ApplicationHandleException) then
      ApplicationHandleException(aPanel)
    else
      raise;
  end;
end;

procedure TsgcTraderUIFrameTick.DoTick(aRegular, aCarriesWake: Boolean);
begin
  // a panel pumping messages inside its FrameTick does not nest frames
  if FInTick then
    Exit;
  FInTick := True;
  try
    if aRegular then
      DoTickRegular(sgcTraderNowMs, aCarriesWake)
    else
      DoTickWoken(sgcTraderNowMs);
  finally
    FInTick := False;
  end;
end;

procedure TsgcTraderUIFrameTick.DoTickWoken(aNowMs: Int64);
var
  i, vCount: Integer;
  vShown: Boolean;
  oPanel: TsgcTraderPanel;
begin
  // the hub published a book, trades or candles snapshot: the latency
  // sensitive panels on screen tick now, the others wait for a regular frame
  Inc(FWakeCount);
  vCount := FPanels.Count;
  for i := 0 to vCount - 1 do
  begin
    if i >= FPanels.Count then
      Break;
    oPanel := FPanels[i];
    try
      if oPanel.IsLatencySensitive and oPanel.UpdateOnScreen(aNowMs, vShown)
      then
        DoTickPanel(oPanel, aNowMs);
    except
      if Assigned(ApplicationHandleException) then
        ApplicationHandleException(oPanel)
      else
        raise;
    end;
  end;
end;

procedure TsgcTraderUIFrameTick.DoTickRegular(aNowMs: Int64;
  aCarriesWake: Boolean);
var
  i, n, vCount: Integer;
  vShown: Boolean;
  vLastRegularMs: Int64;
  oPanel: TsgcTraderPanel;
begin
  Inc(FTickCount);
  vLastRegularMs := FLastRegularMs;
  FLastRegularMs := aNowMs;
  vCount := FPanels.Count;
  if Length(FState) < vCount then
    SetLength(FState, vCount);
  // a panel off screen skips the frame; the latency sensitive panels and a
  // panel on screen again tick first, except a latency sensitive panel that
  // a woken frame ticked in this period: the woken frames feed it, unless
  // this frame carries a wake
  for i := 0 to vCount - 1 do
  begin
    FState[i] := CS_FRAME_OFF;
    if i >= FPanels.Count then
      Continue;
    oPanel := FPanels[i];
    try
      if oPanel.UpdateOnScreen(aNowMs, vShown) then
      begin
        FState[i] := CS_FRAME_DUE;
        if vShown or oPanel.IsLatencySensitive then
        begin
          FState[i] := CS_FRAME_DONE;
          if vShown or not sgcTraderFrameRegularSkips(True, aCarriesWake,
            oPanel.LastTickMs, vLastRegularMs, aNowMs, 1000 div FHz,
            CS_FRAME_STARVE_MS) then
            DoTickPanel(oPanel, aNowMs);
        end;
      end;
    except
      if Assigned(ApplicationHandleException) then
        ApplicationHandleException(oPanel)
      else
        raise;
    end;
  end;
  // no panel starves: on screen it ticks at least every CS_FRAME_STARVE_MS
  for i := 0 to vCount - 1 do
    if (i < FPanels.Count) and (FState[i] = CS_FRAME_DUE) and
      (aNowMs - FPanels[i].LastTickMs + 1000 div FHz > CS_FRAME_STARVE_MS) then
    begin
      FState[i] := CS_FRAME_DONE;
      DoTickPanel(FPanels[i], aNowMs);
    end;
  // the others round robin while the frame budget lasts
  n := 0;
  while (n < vCount) and (sgcTraderNowMs - aNowMs < CS_FRAME_BUDGET_MS) do
  begin
    i := (FNext + n) mod vCount;
    Inc(n);
    if (i < FPanels.Count) and (FState[i] = CS_FRAME_DUE) then
    begin
      FState[i] := CS_FRAME_DONE;
      FNext := i + 1;
      DoTickPanel(FPanels[i], aNowMs);
    end;
  end;
  try
    if Assigned(FOnTick) then
      FOnTick(Self, aNowMs);
  except
    if Assigned(ApplicationHandleException) then
      ApplicationHandleException(Self)
    else
      raise;
  end;
end;

initialization

if not QueryPerformanceFrequency(GFrequency) or (GFrequency <= 0) then
  GFrequency := 1000;

end.
