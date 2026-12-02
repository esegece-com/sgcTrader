{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Bus;

{$I sgcVer.inc}
{ Hand off from engine threads to the UI. Each instance guards its state
  with one TLightweightMREW (a slim reader writer lock).

  TsgcTraderSlot<T>: latest value wins (order book tops, tickers, account
  snapshots).
  - Publish: any thread, any number of writers. Copies the value under the
  lock and increments Version (Int64, starts at 0).
  - TryRead: any thread, usually the UI on its frame tick. Returns True only
  when Version is newer than aLastVersion; then it copies the value under
  the lock and sets aLastVersion to the version of that value. The
  unchanged check reads Version without taking the lock. On False aValue
  is Default(T), so read into a local and keep your own copy on True.
  Intermediate values may be skipped, a value is never torn.

  TsgcTraderQueue<T>: discrete events (order changes, fills, notifications).
  - Push: any thread, multiple producers. Non critical items are dropped
  (newest first, Push returns False, DroppedCount increments) when the
  queue already holds Capacity items or more. Critical items are always
  accepted, so the queue may grow beyond Capacity.
  - Drain, WaitFor: ONE consumer thread at a time. Drain returns up to aMax
  items in push order (Length(aItems) = Result; aMax <= 0 returns 0).
  - Count and IsEmpty read the counter without taking the lock. That is
  safe for the single consumer: a stale read can only miss items pushed
  a moment ago, which the next poll picks up.
  - WaitFor(aTimeoutMs): for a consumer thread that blocks instead of
  polling. Returns True at once when items are queued, otherwise waits on
  an internal auto reset event that Push signals when the queue goes from
  empty to not empty. It returns whether items are queued, and may return
  False before the timeout (spurious wake); loop on it. }

interface

uses
  System.SysUtils, System.SyncObjs, System.Generics.Collections;

type
  TsgcTraderSlot<T: record > = class
  private
    FVersion: Int64;
    FLock: TLightweightMREW;
    FValue: T;
    function GetVersion: Int64;
  public
    procedure Publish(const aValue: T);
    function TryRead(var aLastVersion: Int64; out aValue: T): Boolean;
    property Version: Int64 read GetVersion;
  end;

  TsgcTraderQueue<T> = class
  private
    FCount: Integer;
    FCapacity: Integer;
    FDroppedCount: Int64;
    FLock: TLightweightMREW;
    FItems: TQueue<T>;
    FWakeEvent: TEvent;
    function GetCount: Integer;
    function GetDroppedCount: Int64;
  public
    constructor Create(aCapacity: Integer = 10000);
    destructor Destroy; override;
    { returns False when a non critical item was dropped }
    function Push(const aValue: T; aCritical: Boolean = False): Boolean;
    function Drain(var aItems: TArray<T>; aMax: Integer): Integer;
    function IsEmpty: Boolean;
    function WaitFor(aTimeoutMs: Cardinal): Boolean;
    property Capacity: Integer read FCapacity;
    property Count: Integer read GetCount;
    property DroppedCount: Int64 read GetDroppedCount;
  end;

implementation

{ TsgcTraderSlot<T> }

function TsgcTraderSlot<T>.GetVersion: Int64;
begin
  Result := TInterlocked.Read(FVersion);
end;

procedure TsgcTraderSlot<T>.Publish(const aValue: T);
begin
  FLock.BeginWrite;
  try
    FValue := aValue;
    TInterlocked.Increment(FVersion);
  finally
    FLock.EndWrite;
  end;
end;

function TsgcTraderSlot<T>.TryRead(var aLastVersion: Int64;
  out aValue: T): Boolean;
begin
  if TInterlocked.Read(FVersion) <= aLastVersion then
  begin
    aValue := Default (T);
    Exit(False);
  end;
  FLock.BeginRead;
  try
    aValue := FValue;
    aLastVersion := FVersion;
  finally
    FLock.EndRead;
  end;
  Result := True;
end;

{ TsgcTraderQueue<T> }

constructor TsgcTraderQueue<T>.Create(aCapacity: Integer);
begin
  inherited Create;
  if aCapacity < 1 then
    raise EArgumentOutOfRangeException.Create('Capacity must be positive');
  FCapacity := aCapacity;
  FItems := TQueue<T>.Create;
  FWakeEvent := TEvent.Create(nil, False, False, '');
end;

destructor TsgcTraderQueue<T>.Destroy;
begin
  FWakeEvent.Free;
  FItems.Free;
  inherited;
end;

function TsgcTraderQueue<T>.GetCount: Integer;
begin
  // written under the lock only; an aligned 32 bit read is atomic
  Result := FCount;
end;

function TsgcTraderQueue<T>.GetDroppedCount: Int64;
begin
  FLock.BeginRead;
  try
    Result := FDroppedCount;
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderQueue<T>.IsEmpty: Boolean;
begin
  Result := FCount = 0;
end;

function TsgcTraderQueue<T>.Push(const aValue: T; aCritical: Boolean): Boolean;
var
  vWake: Boolean;
begin
  vWake := False;
  FLock.BeginWrite;
  try
    Result := aCritical or (FItems.Count < FCapacity);
    if Result then
    begin
      FItems.Enqueue(aValue);
      FCount := FItems.Count;
      vWake := FCount = 1;
    end
    else
      Inc(FDroppedCount);
  finally
    FLock.EndWrite;
  end;
  if vWake then
    FWakeEvent.SetEvent;
end;

function TsgcTraderQueue<T>.Drain(var aItems: TArray<T>; aMax: Integer)
  : Integer;
var
  i: Integer;
begin
  Result := 0;
  if (aMax <= 0) or (FCount = 0) then
  begin
    SetLength(aItems, 0);
    Exit;
  end;
  FLock.BeginWrite;
  try
    Result := FItems.Count;
    if Result > aMax then
      Result := aMax;
    SetLength(aItems, Result);
    for i := 0 to Result - 1 do
      aItems[i] := FItems.Dequeue;
    FCount := FItems.Count;
  finally
    FLock.EndWrite;
  end;
end;

function TsgcTraderQueue<T>.WaitFor(aTimeoutMs: Cardinal): Boolean;
begin
  if FCount > 0 then
    Exit(True);
  FWakeEvent.WaitFor(aTimeoutMs);
  Result := FCount > 0;
end;

end.
