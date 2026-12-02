{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Session;

{$I sgcVer.inc}
{ TsgcTraderSession: one per broker connection. A state machine fed by the
  adapter and the engine that decides when trading is allowed.

  Threading contract
  - Every public method and property may be used from any thread. All state
  is guarded by one internal critical section.
  - OnStateChanged is invoked OUTSIDE the lock, one notification at a time
  and in transition order. When a transition happens while another thread,
  or the handler itself re-entering the session, is already delivering
  notifications, the transition is queued and the delivering thread
  reports it next. So the handler may run on any input thread and may call
  any method of the session without deadlock. Assign it before Start.
  - The time source may be called with the lock held. It must be cheap and
  must not call back into the session.

  States
  - tssStopped: before Start and after Stop. Inputs other than Start are
  ignored while stopped. Start always resets every input.
  - Without credentials (Start(False)): tssLive while the public channel is
  up, tssConnecting otherwise. Private inputs are ignored and
  TradingAllowed is always False ("No API key").
  - With credentials, evaluated in this order:
  AuthFailed received (kept until PrivateReady, Start or Stop): tssDegraded;
  private channel not connected: tssConnecting;
  connected but not PrivateReady: tssAuthenticating;
  ready but no successful reconcile since that PrivateReady: tssSyncing;
  reconciled but the public channel is down: tssDegraded (market data
  down, risk checks need fresh reference prices);
  otherwise tssLive.
  - PublicDegraded (kept until PublicRestored, Start or Stop): a part of the
  public market data is dead while the public channel is up; what would be
  tssLive is tssDegraded, with or without credentials, and with
  credentials its reason is the BlockReason.
  - TradingAllowed is True only in tssLive with credentials and while no
  RateBlocked period is running. RateBlocked does not change State, it is
  evaluated with the time source when TradingAllowed or BlockReason is
  read.

  Reconcile
  - PrivateConnected, PrivateReady, PrivateDisconnected and AuthFailed
  discard any reconcile result. After every PrivateReady the engine calls
  ReconcileStarted and then ReconcileDone. A ReconcileDone that has no
  ReconcileStarted after the latest PrivateReady is stale and ignored.
  - ReconcileDone(False) clears the reconciled flag, so trading stays off
  until a later successful reconcile.

  Market data
  - PublicMessage(aExchangeTimeMs) records liveness for IsStale and, when
  aExchangeTimeMs > 0, a latency sample (local receive time plus
  ClockOffsetMs, the server minus local offset of the broker clock, minus
  exchange time) smoothed with an exponential moving average, alpha 0.2.
  A sample below 0 (the local clock is behind the exchange and the offset is
  not known yet) or above 60 s (a stale event) is ignored, so it never
  pulls the average to 0. LatencyMs is 0 before the first sample.
  ClockOffsetMs is 0 until set and survives Start.
  - TradingAllowed does not look at staleness. Callers combine it with
  IsStale and their own threshold. }

interface

uses
  System.SysUtils, System.SyncObjs, System.Generics.Collections;

type
  TsgcTraderSessionState = (tssStopped, tssConnecting, tssAuthenticating,
    tssSyncing, tssLive, tssDegraded);

  { returns the current time, Int64 milliseconds UTC epoch }
  TsgcTraderSessionTimeSource = TFunc<Int64>;

  TsgcTraderSessionTransition = record
    Time: Int64;
    FromState: TsgcTraderSessionState;
    ToState: TsgcTraderSessionState;
    Reason: string;
  end;

  TsgcTraderSessionStateEvent = procedure(Sender: TObject;
    aOld, aNew: TsgcTraderSessionState; const aReason: string) of object;

  TsgcTraderSession = class
  private
    FLock: TCriticalSection;
    FTimeSource: TsgcTraderSessionTimeSource;
    FOnStateChanged: TsgcTraderSessionStateEvent;
    FStarted: Boolean;
    FHasCredentials: Boolean;
    FPublicUp: Boolean;
    FPublicDegraded: Boolean;
    FPublicDegradedReason: string;
    FPrivateConnected: Boolean;
    FPrivateReady: Boolean;
    FReconciling: Boolean;
    FReconciled: Boolean;
    FReconcileFailed: Boolean;
    FReconcileError: string;
    FAuthFailed: Boolean;
    FAuthError: string;
    FRateBlockedUntil: Int64;
    FHasPublicMessage: Boolean;
    FLastPublicMessage: Int64;
    FHasLatency: Boolean;
    FLatencyMs: Double;
    FClockOffsetMs: Int64;
    FState: TsgcTraderSessionState;
    FHistory: TArray<TsgcTraderSessionTransition>;
    FHistoryStart: Integer;
    FHistoryCount: Integer;
    FPending: TQueue<TsgcTraderSessionTransition>;
    FDispatching: Boolean;
    function DoNow: Int64;
    function DoEvaluate: TsgcTraderSessionState;
    function DoBlockReason(aNow: Int64): string;
    procedure DoResetReconcile;
    procedure DoResetInputs;
    procedure DoUpdate(const aReason: string);
    procedure DoDispatch;
    function GetState: TsgcTraderSessionState;
    function GetTradingAllowed: Boolean;
    function GetBlockReason: string;
    function GetMarketDataLive: Boolean;
    function GetLatencyMs: Double;
    function GetClockOffsetMs: Int64;
    procedure SetClockOffsetMs(const aValue: Int64);
    function GetOnStateChanged: TsgcTraderSessionStateEvent;
    procedure SetOnStateChanged(const aValue: TsgcTraderSessionStateEvent);
  public
    { aTimeSource nil uses the system clock (UTC epoch ms) }
    constructor Create(const aTimeSource: TsgcTraderSessionTimeSource = nil);
    destructor Destroy; override;
    { inputs, any thread }
    procedure Start(aHasCredentials: Boolean);
    procedure Stop;
    procedure PublicConnected;
    procedure PublicDisconnected;
    { a second public connection of the venue (one the books do not use)
      delivers nothing while the public channel is up }
    procedure PublicDegraded(const aReason: string);
    procedure PublicRestored;
    procedure PrivateConnected;
    { auth accepted and private channels confirmed }
    procedure PrivateReady;
    procedure PrivateDisconnected;
    procedure AuthFailed(const aReason: string);
    procedure ReconcileStarted;
    procedure ReconcileDone(aSuccess: Boolean; const aReason: string = '');
    { trading blocked while the time source is below aUntilMs; a shorter
      block never replaces a longer one }
    procedure RateBlocked(aUntilMs: Int64);
    { aExchangeTimeMs <= 0: liveness only, no latency sample }
    procedure PublicMessage(aExchangeTimeMs: Int64);
    { True when no PublicMessage arrived for longer than aThresholdMs, or
      none since Start }
    function IsStale(aThresholdMs: Int64): Boolean;
    { last 100 transitions, oldest first }
    function History: TArray<TsgcTraderSessionTransition>;
    property State: TsgcTraderSessionState read GetState;
    property TradingAllowed: Boolean read GetTradingAllowed;
    { short English text for the UI, empty when trading is allowed }
    property BlockReason: string read GetBlockReason;
    property MarketDataLive: Boolean read GetMarketDataLive;
    property LatencyMs: Double read GetLatencyMs;
    { server time minus local time (TsgcTraderClock.Offset), any thread;
      applied to the next latency samples }
    property ClockOffsetMs: Int64 read GetClockOffsetMs write SetClockOffsetMs;
    property OnStateChanged: TsgcTraderSessionStateEvent read GetOnStateChanged
      write SetOnStateChanged;
  end;

implementation

uses
  System.DateUtils;

const
  CS_HISTORY_SIZE = 100;
  CS_LATENCY_ALPHA = 0.2;
  CS_LATENCY_MAX_MS = 60000;

resourcestring
  S_SESSION_STOPPED = 'Stopped';
  S_SESSION_NO_API_KEY = 'No API key';
  S_SESSION_AUTH_FAILED = 'Authentication failed';
  S_SESSION_AUTH_FAILED_FMT = 'Authentication failed: %s';
  S_SESSION_ACCOUNT_CONNECTING = 'Connecting account channel';
  S_SESSION_AUTHENTICATING = 'Authenticating';
  S_SESSION_RECONCILING = 'Reconciling account';
  S_SESSION_RECONCILE_FAILED = 'Reconcile failed';
  S_SESSION_RECONCILE_FAILED_FMT = 'Reconcile failed: %s';
  S_SESSION_MARKET_DATA_DOWN = 'Market data down';
  S_SESSION_MARKET_DATA_DEGRADED = 'Market data degraded';
  S_SESSION_MARKET_DATA_DEGRADED_FMT = 'Market data degraded: %s';
  S_SESSION_RATE_LIMITED = 'Rate limited';
  S_SESSION_REASON_START = 'Start';
  S_SESSION_REASON_STOP = 'Stop';
  S_SESSION_REASON_PUBLIC_CONNECTED = 'Public connected';
  S_SESSION_REASON_PUBLIC_DISCONNECTED = 'Public disconnected';
  S_SESSION_REASON_PUBLIC_DEGRADED = 'Public degraded';
  S_SESSION_REASON_PUBLIC_RESTORED = 'Public restored';
  S_SESSION_REASON_PRIVATE_CONNECTED = 'Private connected';
  S_SESSION_REASON_PRIVATE_READY = 'Private ready';
  S_SESSION_REASON_PRIVATE_DISCONNECTED = 'Private disconnected';
  S_SESSION_REASON_RECONCILE_DONE = 'Reconcile done';

function sgcTraderSessionUtcNow: Int64;
begin
  Result := Round((TTimeZone.Local.ToUniversalTime(Now) - UnixDateDelta) *
    MSecsPerDay);
end;

function sgcTraderSessionWithReason(const aText, aFormat,
  aReason: string): string;
begin
  if aReason <> '' then
    Result := Format(aFormat, [aReason])
  else
    Result := aText;
end;

constructor TsgcTraderSession.Create(const aTimeSource
  : TsgcTraderSessionTimeSource);
begin
  inherited Create;
  FLock := TCriticalSection.Create;
  FPending := TQueue<TsgcTraderSessionTransition>.Create;
  SetLength(FHistory, CS_HISTORY_SIZE);
  if Assigned(aTimeSource) then
    FTimeSource := aTimeSource
  else
    FTimeSource := sgcTraderSessionUtcNow;
  FState := tssStopped;
end;

destructor TsgcTraderSession.Destroy;
begin
  FPending.Free;
  FLock.Free;
  inherited;
end;

function TsgcTraderSession.DoNow: Int64;
begin
  Result := FTimeSource();
end;

function TsgcTraderSession.DoEvaluate: TsgcTraderSessionState;
begin
  if not FStarted then
    Result := tssStopped
  else if not FHasCredentials then
  begin
    if FPublicUp and FPublicDegraded then
      Result := tssDegraded
    else if FPublicUp then
      Result := tssLive
    else
      Result := tssConnecting;
  end
  else if FAuthFailed then
    Result := tssDegraded
  else if not FPrivateConnected then
    Result := tssConnecting
  else if not FPrivateReady then
    Result := tssAuthenticating
  else if not FReconciled then
    Result := tssSyncing
  else if not FPublicUp or FPublicDegraded then
    Result := tssDegraded
  else
    Result := tssLive;
end;

function TsgcTraderSession.DoBlockReason(aNow: Int64): string;
begin
  if not FStarted then
    Result := S_SESSION_STOPPED
  else if not FHasCredentials then
    Result := S_SESSION_NO_API_KEY
  else if FAuthFailed then
    Result := sgcTraderSessionWithReason(S_SESSION_AUTH_FAILED,
      S_SESSION_AUTH_FAILED_FMT, FAuthError)
  else if not FPrivateConnected then
    Result := S_SESSION_ACCOUNT_CONNECTING
  else if not FPrivateReady then
    Result := S_SESSION_AUTHENTICATING
  else if not FReconciled then
  begin
    if FReconcileFailed then
      Result := sgcTraderSessionWithReason(S_SESSION_RECONCILE_FAILED,
        S_SESSION_RECONCILE_FAILED_FMT, FReconcileError)
    else
      Result := S_SESSION_RECONCILING;
  end
  else if not FPublicUp then
    Result := S_SESSION_MARKET_DATA_DOWN
  else if FPublicDegraded then
    Result := sgcTraderSessionWithReason(S_SESSION_MARKET_DATA_DEGRADED,
      S_SESSION_MARKET_DATA_DEGRADED_FMT, FPublicDegradedReason)
  else if aNow < FRateBlockedUntil then
    Result := S_SESSION_RATE_LIMITED
  else
    Result := '';
end;

procedure TsgcTraderSession.DoResetReconcile;
begin
  FReconciling := False;
  FReconciled := False;
  FReconcileFailed := False;
  FReconcileError := '';
end;

procedure TsgcTraderSession.DoResetInputs;
begin
  FStarted := False;
  FHasCredentials := False;
  FPublicUp := False;
  FPublicDegraded := False;
  FPublicDegradedReason := '';
  FPrivateConnected := False;
  FPrivateReady := False;
  DoResetReconcile;
  FAuthFailed := False;
  FAuthError := '';
  FRateBlockedUntil := 0;
  FHasPublicMessage := False;
  FLastPublicMessage := 0;
  FHasLatency := False;
  FLatencyMs := 0;
end;

procedure TsgcTraderSession.DoUpdate(const aReason: string);
var
  vNew: TsgcTraderSessionState;
  vTransition: TsgcTraderSessionTransition;
begin
  // lock held
  vNew := DoEvaluate;
  if vNew = FState then
    Exit;
  vTransition.Time := DoNow;
  vTransition.FromState := FState;
  vTransition.ToState := vNew;
  vTransition.Reason := aReason;
  FState := vNew;
  if FHistoryCount < CS_HISTORY_SIZE then
  begin
    FHistory[(FHistoryStart + FHistoryCount) mod CS_HISTORY_SIZE] :=
      vTransition;
    Inc(FHistoryCount);
  end
  else
  begin
    FHistory[FHistoryStart] := vTransition;
    FHistoryStart := (FHistoryStart + 1) mod CS_HISTORY_SIZE;
  end;
  FPending.Enqueue(vTransition);
end;

procedure TsgcTraderSession.DoDispatch;
var
  vHave: Boolean;
  vTransition: TsgcTraderSessionTransition;
  vHandler: TsgcTraderSessionStateEvent;
begin
  // lock NOT held; only one thread delivers at a time
  FLock.Enter;
  try
    if FDispatching or (FPending.Count = 0) then
      Exit;
    FDispatching := True;
  finally
    FLock.Leave;
  end;
  try
    repeat
      vHandler := nil;
      FLock.Enter;
      try
        vHave := FPending.Count > 0;
        if vHave then
        begin
          vTransition := FPending.Dequeue;
          vHandler := FOnStateChanged;
        end
        else
          FDispatching := False;
      finally
        FLock.Leave;
      end;
      if vHave and Assigned(vHandler) then
        vHandler(Self, vTransition.FromState, vTransition.ToState,
          vTransition.Reason);
    until not vHave;
  except
    // a raising handler must not leave the session unable to notify
    FLock.Enter;
    try
      FDispatching := False;
    finally
      FLock.Leave;
    end;
    raise;
  end;
end;

procedure TsgcTraderSession.Start(aHasCredentials: Boolean);
begin
  FLock.Enter;
  try
    DoResetInputs;
    FStarted := True;
    FHasCredentials := aHasCredentials;
    DoUpdate(S_SESSION_REASON_START);
  finally
    FLock.Leave;
  end;
  DoDispatch;
end;

procedure TsgcTraderSession.Stop;
begin
  FLock.Enter;
  try
    DoResetInputs;
    DoUpdate(S_SESSION_REASON_STOP);
  finally
    FLock.Leave;
  end;
  DoDispatch;
end;

procedure TsgcTraderSession.PublicConnected;
begin
  FLock.Enter;
  try
    if FStarted then
    begin
      FPublicUp := True;
      DoUpdate(S_SESSION_REASON_PUBLIC_CONNECTED);
    end;
  finally
    FLock.Leave;
  end;
  DoDispatch;
end;

procedure TsgcTraderSession.PublicDisconnected;
begin
  FLock.Enter;
  try
    if FStarted then
    begin
      FPublicUp := False;
      DoUpdate(S_SESSION_REASON_PUBLIC_DISCONNECTED);
    end;
  finally
    FLock.Leave;
  end;
  DoDispatch;
end;

procedure TsgcTraderSession.PublicDegraded(const aReason: string);
begin
  FLock.Enter;
  try
    if FStarted then
    begin
      FPublicDegraded := True;
      FPublicDegradedReason := aReason;
      DoUpdate(S_SESSION_REASON_PUBLIC_DEGRADED);
    end;
  finally
    FLock.Leave;
  end;
  DoDispatch;
end;

procedure TsgcTraderSession.PublicRestored;
begin
  FLock.Enter;
  try
    if FStarted and FPublicDegraded then
    begin
      FPublicDegraded := False;
      FPublicDegradedReason := '';
      DoUpdate(S_SESSION_REASON_PUBLIC_RESTORED);
    end;
  finally
    FLock.Leave;
  end;
  DoDispatch;
end;

procedure TsgcTraderSession.PrivateConnected;
begin
  FLock.Enter;
  try
    if FStarted and FHasCredentials then
    begin
      // a new connection is not authenticated and not reconciled yet
      FPrivateConnected := True;
      FPrivateReady := False;
      DoResetReconcile;
      DoUpdate(S_SESSION_REASON_PRIVATE_CONNECTED);
    end;
  finally
    FLock.Leave;
  end;
  DoDispatch;
end;

procedure TsgcTraderSession.PrivateReady;
begin
  FLock.Enter;
  try
    if FStarted and FHasCredentials then
    begin
      FPrivateConnected := True;
      FPrivateReady := True;
      FAuthFailed := False;
      FAuthError := '';
      // an in flight reconcile started before this point is stale
      DoResetReconcile;
      DoUpdate(S_SESSION_REASON_PRIVATE_READY);
    end;
  finally
    FLock.Leave;
  end;
  DoDispatch;
end;

procedure TsgcTraderSession.PrivateDisconnected;
begin
  FLock.Enter;
  try
    if FStarted and FHasCredentials then
    begin
      FPrivateConnected := False;
      FPrivateReady := False;
      DoResetReconcile;
      DoUpdate(S_SESSION_REASON_PRIVATE_DISCONNECTED);
    end;
  finally
    FLock.Leave;
  end;
  DoDispatch;
end;

procedure TsgcTraderSession.AuthFailed(const aReason: string);
begin
  FLock.Enter;
  try
    if FStarted and FHasCredentials then
    begin
      FAuthFailed := True;
      FAuthError := aReason;
      FPrivateReady := False;
      DoResetReconcile;
      DoUpdate(sgcTraderSessionWithReason(S_SESSION_AUTH_FAILED,
        S_SESSION_AUTH_FAILED_FMT, aReason));
    end;
  finally
    FLock.Leave;
  end;
  DoDispatch;
end;

procedure TsgcTraderSession.ReconcileStarted;
begin
  FLock.Enter;
  try
    if FStarted and FHasCredentials and FPrivateReady then
    begin
      FReconciling := True;
      FReconcileFailed := False;
      FReconcileError := '';
    end;
  finally
    FLock.Leave;
  end;
end;

procedure TsgcTraderSession.ReconcileDone(aSuccess: Boolean;
  const aReason: string);
var
  vReason: string;
begin
  FLock.Enter;
  try
    if FStarted and FHasCredentials and FReconciling then
    begin
      FReconciling := False;
      if aSuccess then
      begin
        FReconciled := True;
        FReconcileFailed := False;
        FReconcileError := '';
        vReason := S_SESSION_REASON_RECONCILE_DONE;
      end
      else
      begin
        FReconciled := False;
        FReconcileFailed := True;
        FReconcileError := aReason;
        vReason := sgcTraderSessionWithReason(S_SESSION_RECONCILE_FAILED,
          S_SESSION_RECONCILE_FAILED_FMT, aReason);
      end;
      DoUpdate(vReason);
    end;
  finally
    FLock.Leave;
  end;
  DoDispatch;
end;

procedure TsgcTraderSession.RateBlocked(aUntilMs: Int64);
begin
  FLock.Enter;
  try
    if FStarted and (aUntilMs > FRateBlockedUntil) then
      FRateBlockedUntil := aUntilMs;
  finally
    FLock.Leave;
  end;
end;

procedure TsgcTraderSession.PublicMessage(aExchangeTimeMs: Int64);
var
  vNow, vSample: Int64;
begin
  vNow := DoNow;
  FLock.Enter;
  try
    if not FStarted then
      Exit;
    FHasPublicMessage := True;
    FLastPublicMessage := vNow;
    if aExchangeTimeMs > 0 then
    begin
      vSample := vNow + FClockOffsetMs - aExchangeTimeMs;
      if (vSample < 0) or (vSample > CS_LATENCY_MAX_MS) then
        Exit;
      if FHasLatency then
        FLatencyMs := FLatencyMs + CS_LATENCY_ALPHA * (vSample - FLatencyMs)
      else
      begin
        FLatencyMs := vSample;
        FHasLatency := True;
      end;
    end;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderSession.IsStale(aThresholdMs: Int64): Boolean;
var
  vNow: Int64;
begin
  vNow := DoNow;
  FLock.Enter;
  try
    Result := (not FHasPublicMessage) or
      (vNow - FLastPublicMessage > aThresholdMs);
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderSession.History: TArray<TsgcTraderSessionTransition>;
var
  i: Integer;
begin
  FLock.Enter;
  try
    SetLength(Result, FHistoryCount);
    for i := 0 to FHistoryCount - 1 do
      Result[i] := FHistory[(FHistoryStart + i) mod CS_HISTORY_SIZE];
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderSession.GetState: TsgcTraderSessionState;
begin
  FLock.Enter;
  try
    Result := FState;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderSession.GetTradingAllowed: Boolean;
var
  vNow: Int64;
begin
  vNow := DoNow;
  FLock.Enter;
  try
    Result := FStarted and FHasCredentials and (FState = tssLive) and
      (vNow >= FRateBlockedUntil);
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderSession.GetBlockReason: string;
var
  vNow: Int64;
begin
  vNow := DoNow;
  FLock.Enter;
  try
    Result := DoBlockReason(vNow);
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderSession.GetMarketDataLive: Boolean;
begin
  FLock.Enter;
  try
    Result := FStarted and FPublicUp;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderSession.GetLatencyMs: Double;
begin
  FLock.Enter;
  try
    Result := FLatencyMs;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderSession.GetClockOffsetMs: Int64;
begin
  FLock.Enter;
  try
    Result := FClockOffsetMs;
  finally
    FLock.Leave;
  end;
end;

procedure TsgcTraderSession.SetClockOffsetMs(const aValue: Int64);
begin
  FLock.Enter;
  try
    FClockOffsetMs := aValue;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderSession.GetOnStateChanged: TsgcTraderSessionStateEvent;
begin
  FLock.Enter;
  try
    Result := FOnStateChanged;
  finally
    FLock.Leave;
  end;
end;

procedure TsgcTraderSession.SetOnStateChanged(const aValue
  : TsgcTraderSessionStateEvent);
begin
  FLock.Enter;
  try
    FOnStateChanged := aValue;
  finally
    FLock.Leave;
  end;
end;

end.
