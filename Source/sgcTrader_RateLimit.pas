{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_RateLimit;

{$I sgcVer.inc}

interface

uses
  System.SysUtils, System.SyncObjs, System.Generics.Collections,
  // sgc
  sgcTrader_Clock;

type
  { cost of one request against one named bucket }
  TsgcTraderRateCost = record
    Name: string;
    Cost: Integer;
    class function Create(const aName: string; aCost: Integer)
      : TsgcTraderRateCost; static;
  end;

  { snapshot of one bucket for the UI }
  TsgcTraderRateStat = record
    Name: string;
    { weight counted in the last WindowMs }
    Used: Integer;
    { effective limit: Capacity * SafetyMargin, at least 1 }
    Limit: Integer;
    { capacity published by the exchange }
    Capacity: Integer;
    WindowMs: Integer;
  end;

  { aUntilMs is local time (the limiter time source) }
  TsgcTraderRateBlockedEvent = procedure(Sender: TObject; aUntilMs: Int64)
    of object;

  { Client side rate limiter for one broker, one instance shared by all the
    REST workers of that broker.

    Every bucket is a sliding window log: each accepted request is stored
    with its time and cost, and a request is accepted only when the costs
    stored in the last WindowMs plus its own cost stay within the effective
    limit. So no window of WindowMs, wherever it starts, ever holds more than
    the limit, which is safe for exchanges that count in fixed windows
    (Binance REQUEST_WEIGHT per minute) and in rolling ones (Bybit), and the
    wait reported on refusal is exact. Requests in the same millisecond are
    merged into one entry.

    A request names one or more buckets (TsgcTraderRateCost) and is accepted
    on all of them or on none.

    Penalize / PenalizeFor are called by a worker after a 429 or a 418: every
    acquire fails until the penalty expires. A penalty with aBan True (418, IP
    ban) fires OnBlocked once when it starts a ban; a ban reported again
    while one is active only extends it silently (read BlockedUntil).

    Sync raises the local count of a bucket to a weight reported by the
    server (X-MBX-USED-WEIGHT-1M and similar); a lower server value is
    ignored, because requests still in flight are not counted by the server
    yet.

    Thread safety: every method may be called from any thread, except
    Acquire, which blocks and is for worker threads only: never call it on
    the UI thread, use TryAcquire there. Set OnBlocked before the workers
    start; it runs, outside the internal lock, in the thread that called
    Penalize, so a UI handler must marshal to the main thread. }
  TsgcTraderRateLimiter = class
  private type
    TBucket = class
    private
      FName: string;
      FCapacity: Integer;
      FWindowMs: Integer;
      FTimes: TArray<Int64>;
      FCosts: TArray<Int64>;
      FHead: Integer;
      FCount: Integer;
      FUsed: Int64;
      procedure DoPurge(aNow: Int64);
      procedure DoPush(aTime, aCost: Int64);
      function DoWaitFor(aNow, aExcess: Int64): Int64;
    end;
  private
    FLock: TCriticalSection;
    FWake: TConditionVariableCS;
    FTimeSource: TsgcTraderTimeSource;
    FBuckets: TObjectList<TBucket>;
    FSafetyMargin: Double;
    FPenaltyUntil: Int64;
    FBanUntil: Int64;
    FOnBlocked: TsgcTraderRateBlockedEvent;
    FCancelEvent: TEvent;
    function DoFind(const aName: string): TBucket;
    function DoGet(const aName: string): TBucket;
    function DoLimit(aBucket: TBucket): Int64;
    function DoTryAcquire(const aBuckets: array of TsgcTraderRateCost;
      out aWaitMs: Int64): Boolean;
    procedure DoPenalize(aValueMs: Int64; aRelative, aBan: Boolean);
    function GetSafetyMargin: Double;
    procedure SetSafetyMargin(const aValue: Double);
  public
    { aTimeSource nil uses sgcTraderUtcNowMs }
    constructor Create(const aTimeSource: TsgcTraderTimeSource = nil);
    destructor Destroy; override;
    { a published limit of aCapacity weight per aWindowMs; names are case
      insensitive and unique }
    procedure AddBucket(const aName: string; aCapacity, aWindowMs: Integer);
    { non blocking. On True the costs are counted. On False nothing is
      counted and aWaitMs is the time until the request can fit (penalty
      included), or -1 when a cost is above the effective limit of its
      bucket and can never fit. An unknown bucket name or a negative cost
      raises EArgumentException. }
    function TryAcquire(const aBuckets: array of TsgcTraderRateCost;
      out aWaitMs: Integer): Boolean;
    { blocking, worker threads only (never on the UI thread). Waits on a
      condition variable until the request fits or aTimeoutMs (real elapsed
      time) runs out; aTimeoutMs <= 0 tries once. Returns False on timeout and
      at once when the request can never fit. Returns False, counting
      nothing, while CancelEvent is signaled, within 50 ms of the signal when
      it is already waiting. }
    function Acquire(const aBuckets: array of TsgcTraderRateCost;
      aTimeoutMs: Integer): Boolean;
    { aligns a bucket with the used weight reported by the server }
    procedure Sync(const aName: string; aUsed: Integer);
    { blocks every acquire until aUntilMs (local time; convert a server time
      with TsgcTraderClock.ServerToLocal); never shortens a penalty }
    procedure Penalize(aUntilMs: Int64; aBan: Boolean = False);
    { blocks every acquire for aRetryAfterMs from now (Retry-After) }
    procedure PenalizeFor(aRetryAfterMs: Int64; aBan: Boolean = False);
    { end of the active penalty, or 0 when not blocked }
    function BlockedUntil: Int64;
    { per bucket snapshot, in AddBucket order }
    function Stats: TArray<TsgcTraderRateStat>;
    { fraction of each capacity used as the effective limit, in (0, 1],
      default 0.8 }
    property SafetyMargin: Double read GetSafetyMargin write SetSafetyMargin;
    property OnBlocked: TsgcTraderRateBlockedEvent read FOnBlocked
      write FOnBlocked;
    { optional and not owned, nil by default: the stop event of the owner.
      While it is signaled every Acquire is refused (see Acquire); TryAcquire
      ignores it. The broker sets its REST stop event here, so a REST job
      waiting in Acquire ends when the broker stops. Set it before the
      workers start and clear it before the event is freed. }
    property CancelEvent: TEvent read FCancelEvent write FCancelEvent;
  end;

implementation

uses
  System.Diagnostics;

const
  CS_DEFAULT_SAFETY_MARGIN = 0.8;
  CS_MARGIN_EPSILON = 1E-9;
  // longest wait slice of Acquire while a CancelEvent is set: the event
  // cannot wake the condition variable, so it is polled
  CS_CANCEL_POLL_MS = 50;

class function TsgcTraderRateCost.Create(const aName: string; aCost: Integer)
  : TsgcTraderRateCost;
begin
  Result.Name := aName;
  Result.Cost := aCost;
end;

procedure TsgcTraderRateLimiter.TBucket.DoPurge(aNow: Int64);
begin
  while (FCount > 0) and (FTimes[FHead] + FWindowMs <= aNow) do
  begin
    Dec(FUsed, FCosts[FHead]);
    FHead := (FHead + 1) mod Length(FTimes);
    Dec(FCount);
  end;
  if FCount = 0 then
    FHead := 0;
end;

procedure TsgcTraderRateLimiter.TBucket.DoPush(aTime, aCost: Int64);
var
  i, vIndex: Integer;
  vTimes, vCosts: TArray<Int64>;
begin
  if FCount > 0 then
  begin
    vIndex := (FHead + FCount - 1) mod Length(FTimes);
    // same millisecond (or a time source that went back): merge
    if FTimes[vIndex] >= aTime then
    begin
      Inc(FCosts[vIndex], aCost);
      Inc(FUsed, aCost);
      Exit;
    end;
  end;
  if FCount = Length(FTimes) then
  begin
    SetLength(vTimes, FCount * 2 + 16);
    SetLength(vCosts, Length(vTimes));
    for i := 0 to FCount - 1 do
    begin
      vIndex := (FHead + i) mod Length(FTimes);
      vTimes[i] := FTimes[vIndex];
      vCosts[i] := FCosts[vIndex];
    end;
    FTimes := vTimes;
    FCosts := vCosts;
    FHead := 0;
  end;
  vIndex := (FHead + FCount) mod Length(FTimes);
  FTimes[vIndex] := aTime;
  FCosts[vIndex] := aCost;
  Inc(FCount);
  Inc(FUsed, aCost);
end;

function TsgcTraderRateLimiter.TBucket.DoWaitFor(aNow, aExcess: Int64): Int64;
var
  i, vIndex: Integer;
  vFreed: Int64;
begin
  // time until the oldest entries that free aExcess leave the window
  Result := FWindowMs;
  vFreed := 0;
  for i := 0 to FCount - 1 do
  begin
    vIndex := (FHead + i) mod Length(FTimes);
    Inc(vFreed, FCosts[vIndex]);
    Result := FTimes[vIndex] + FWindowMs - aNow;
    if vFreed >= aExcess then
      Break;
  end;
  if Result < 1 then
    Result := 1;
end;

constructor TsgcTraderRateLimiter.Create(const aTimeSource
  : TsgcTraderTimeSource);
begin
  inherited Create;
  FLock := TCriticalSection.Create;
  FWake := TConditionVariableCS.Create;
  FBuckets := TObjectList<TBucket>.Create(True);
  FSafetyMargin := CS_DEFAULT_SAFETY_MARGIN;
  if Assigned(aTimeSource) then
    FTimeSource := aTimeSource
  else
    FTimeSource := function: Int64 begin Result := sgcTraderUtcNowMs;
end;
end;

destructor TsgcTraderRateLimiter.Destroy;
begin
  FBuckets.Free;
  FWake.Free;
  FLock.Free;
  inherited;
end;

function TsgcTraderRateLimiter.DoFind(const aName: string): TBucket;
var
  i: Integer;
begin
  for i := 0 to FBuckets.Count - 1 do
  begin
    Result := FBuckets[i];
    if SameText(Result.FName, aName) then
      Exit;
  end;
  Result := nil;
end;

function TsgcTraderRateLimiter.DoGet(const aName: string): TBucket;
begin
  Result := DoFind(aName);
  if Result = nil then
    raise EArgumentException.CreateFmt('Unknown rate bucket "%s"', [aName]);
end;

function TsgcTraderRateLimiter.DoLimit(aBucket: TBucket): Int64;
begin
  Result := Trunc(aBucket.FCapacity * FSafetyMargin + CS_MARGIN_EPSILON);
  if Result < 1 then
    Result := 1;
end;

function TsgcTraderRateLimiter.DoTryAcquire(const aBuckets
  : array of TsgcTraderRateCost; out aWaitMs: Int64): Boolean;
var
  vList: TArray<TBucket>;
  vNeed: TArray<Int64>;
  vBucket: TBucket;
  vNow, vLimit, vWait: Int64;
  i, j, vCount: Integer;
begin
  Result := False;
  aWaitMs := 0;
  // sum the costs per bucket, a bucket may be named more than once
  SetLength(vList, Length(aBuckets));
  SetLength(vNeed, Length(aBuckets));
  vCount := 0;
  for i := Low(aBuckets) to High(aBuckets) do
  begin
    if aBuckets[i].Cost < 0 then
      raise EArgumentOutOfRangeException.CreateFmt
        ('Negative cost for rate bucket "%s"', [aBuckets[i].Name]);
    vBucket := DoGet(aBuckets[i].Name);
    if aBuckets[i].Cost = 0 then
      Continue;
    j := 0;
    while (j < vCount) and (vList[j] <> vBucket) do
      Inc(j);
    if j = vCount then
    begin
      vList[j] := vBucket;
      vNeed[j] := 0;
      Inc(vCount);
    end;
    Inc(vNeed[j], aBuckets[i].Cost);
  end;
  for j := 0 to vCount - 1 do
    if vNeed[j] > DoLimit(vList[j]) then
    begin
      aWaitMs := -1;
      Exit;
    end;
  // all or nothing: check every bucket first, count only when all fit
  vNow := FTimeSource();
  if FPenaltyUntil > vNow then
    aWaitMs := FPenaltyUntil - vNow;
  for j := 0 to vCount - 1 do
  begin
    vBucket := vList[j];
    vBucket.DoPurge(vNow);
    vLimit := DoLimit(vBucket);
    if vBucket.FUsed + vNeed[j] > vLimit then
    begin
      vWait := vBucket.DoWaitFor(vNow, vBucket.FUsed + vNeed[j] - vLimit);
      if vWait > aWaitMs then
        aWaitMs := vWait;
    end;
  end;
  if aWaitMs > 0 then
    Exit;
  for j := 0 to vCount - 1 do
    vList[j].DoPush(vNow, vNeed[j]);
  Result := True;
end;

procedure TsgcTraderRateLimiter.DoPenalize(aValueMs: Int64;
  aRelative, aBan: Boolean);
var
  vNow, vUntil: Int64;
  vFire: Boolean;
begin
  vFire := False;
  FLock.Enter;
  try
    vNow := FTimeSource();
    if aRelative then
      vUntil := vNow + aValueMs
    else
      vUntil := aValueMs;
    if vUntil > FPenaltyUntil then
      FPenaltyUntil := vUntil;
    if aBan and (vUntil > vNow) then
    begin
      // one event per ban: a ban reported again while active only extends it
      vFire := FBanUntil <= vNow;
      if vUntil > FBanUntil then
        FBanUntil := vUntil;
    end;
    vUntil := FPenaltyUntil;
  finally
    FLock.Leave;
  end;
  if vFire and Assigned(FOnBlocked) then
    FOnBlocked(Self, vUntil);
end;

procedure TsgcTraderRateLimiter.AddBucket(const aName: string;
  aCapacity, aWindowMs: Integer);
var
  vBucket: TBucket;
begin
  if aName = '' then
    raise EArgumentException.Create('Rate bucket name is empty');
  if aCapacity < 1 then
    raise EArgumentOutOfRangeException.CreateFmt
      ('Capacity of rate bucket "%s" must be at least 1', [aName]);
  if aWindowMs < 1 then
    raise EArgumentOutOfRangeException.CreateFmt
      ('Window of rate bucket "%s" must be at least 1 ms', [aName]);
  FLock.Enter;
  try
    if DoFind(aName) <> nil then
      raise EArgumentException.CreateFmt('Duplicate rate bucket "%s"', [aName]);
    vBucket := TBucket.Create;
    vBucket.FName := aName;
    vBucket.FCapacity := aCapacity;
    vBucket.FWindowMs := aWindowMs;
    FBuckets.Add(vBucket);
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderRateLimiter.TryAcquire(const aBuckets
  : array of TsgcTraderRateCost; out aWaitMs: Integer): Boolean;
var
  vWait: Int64;
begin
  FLock.Enter;
  try
    Result := DoTryAcquire(aBuckets, vWait);
  finally
    FLock.Leave;
  end;
  if vWait > MaxInt then
    aWaitMs := MaxInt
  else
    aWaitMs := vWait;
end;

function TsgcTraderRateLimiter.Acquire(const aBuckets
  : array of TsgcTraderRateCost; aTimeoutMs: Integer): Boolean;
var
  vWatch: TStopwatch;
  vWait, vLeft: Int64;
  vCancel: TEvent;
begin
  vWatch := TStopwatch.StartNew;
  vCancel := FCancelEvent;
  FLock.Enter;
  try
    repeat
      // the owner is stopping: refuse before anything is counted
      if Assigned(vCancel) and (vCancel.WaitFor(0) = wrSignaled) then
        Exit(False);
      Result := DoTryAcquire(aBuckets, vWait);
      if Result or (vWait < 0) then
        Exit;
      vLeft := aTimeoutMs - vWatch.ElapsedMilliseconds;
      if vLeft <= 0 then
        Exit;
      if vWait > vLeft then
        vWait := vLeft;
      if Assigned(vCancel) and (vWait > CS_CANCEL_POLL_MS) then
        vWait := CS_CANCEL_POLL_MS;
      // releases the lock while waiting, re-enters it before returning
      FWake.WaitFor(FLock, Cardinal(vWait));
    until False;
  finally
    FLock.Leave;
  end;
end;

procedure TsgcTraderRateLimiter.Sync(const aName: string; aUsed: Integer);
var
  vBucket: TBucket;
  vNow: Int64;
begin
  FLock.Enter;
  try
    vBucket := DoGet(aName);
    vNow := FTimeSource();
    vBucket.DoPurge(vNow);
    if aUsed > vBucket.FUsed then
      vBucket.DoPush(vNow, aUsed - vBucket.FUsed);
  finally
    FLock.Leave;
  end;
end;

procedure TsgcTraderRateLimiter.Penalize(aUntilMs: Int64; aBan: Boolean);
begin
  DoPenalize(aUntilMs, False, aBan);
end;

procedure TsgcTraderRateLimiter.PenalizeFor(aRetryAfterMs: Int64;
  aBan: Boolean);
begin
  DoPenalize(aRetryAfterMs, True, aBan);
end;

function TsgcTraderRateLimiter.BlockedUntil: Int64;
begin
  FLock.Enter;
  try
    Result := FPenaltyUntil;
    if Result <= FTimeSource() then
      Result := 0;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderRateLimiter.Stats: TArray<TsgcTraderRateStat>;
var
  i: Integer;
  vNow: Int64;
  vBucket: TBucket;
begin
  FLock.Enter;
  try
    vNow := FTimeSource();
    SetLength(Result, FBuckets.Count);
    for i := 0 to FBuckets.Count - 1 do
    begin
      vBucket := FBuckets[i];
      vBucket.DoPurge(vNow);
      Result[i].Name := vBucket.FName;
      if vBucket.FUsed > MaxInt then
        Result[i].Used := MaxInt
      else
        Result[i].Used := vBucket.FUsed;
      Result[i].Limit := DoLimit(vBucket);
      Result[i].Capacity := vBucket.FCapacity;
      Result[i].WindowMs := vBucket.FWindowMs;
    end;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderRateLimiter.GetSafetyMargin: Double;
begin
  FLock.Enter;
  try
    Result := FSafetyMargin;
  finally
    FLock.Leave;
  end;
end;

procedure TsgcTraderRateLimiter.SetSafetyMargin(const aValue: Double);
begin
  if (aValue <= 0) or (aValue > 1) then
    raise EArgumentOutOfRangeException.Create
      ('SafetyMargin must be above 0 and at most 1');
  FLock.Enter;
  try
    FSafetyMargin := aValue;
  finally
    FLock.Leave;
  end;
  // a higher margin can let waiting workers through at once
  FWake.ReleaseAll;
end;

end.
