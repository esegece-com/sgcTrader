{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Orders;

{$I sgcVer.inc}

interface

uses
  System.SysUtils, System.SyncObjs, System.Generics.Collections,
  System.DateUtils,
  // sgc
  sgcTrader_Decimal, sgcTrader_Types;

const
  CS_SGCTRADER_ORDERID_PREFIX = 'sgct';
  CS_SGCTRADER_ORDERID_MIN_LEN = 16;
  CS_SGCTRADER_ORDER_TIMEOUT_MS = 5000;
  CS_SGCTRADER_ORDER_HISTORY_SIZE = 1000;
  CS_SGCTRADER_ORDER_FILLS_SIZE = 5000;

type
  { current time, Int64 milliseconds UTC epoch }
  TsgcTraderOrderClock = TFunc<Int64>;

  TsgcTraderOrderChangedEvent = procedure(Sender: TObject;
    const aOrder: TsgcTraderOrder) of object;

  { order manager (OMS) of one broker account.

    Threads: every public method may be called from any thread. Assign
    OnOrderChanged before the manager is shared between threads. The handler
    runs in the thread that made the change, after the internal lock is
    released, so it may call back into the manager.

    State machine: Submit -> pending_new; OnAck -> new; OnUpdate applies
    the exchange status, FilledQty, AvgFillPrice and an amend the exchange
    confirmed (Price, Qty); OnReject -> rejected;
    RequestCancel -> pending_cancel; OnCancelRejected restores the status
    before the cancel; CheckTimeouts and Reconcile -> unknown. An event that
    breaks the state machine (unknown order, wrong state, stale update, id
    conflict) is ignored and counted in InvalidCount, it never raises. A
    duplicate event that changes nothing returns False and is not counted.

    Staleness: an update is ignored when its FilledQty is below the current
    one or its UpdateTime is older than the newest exchange UpdateTime
    already applied. Exchange times are only compared with other OnUpdate or
    Reconcile times, never with the local clock or with OnAck times. A final
    status is terminal, only a late fill correction may still raise
    FilledQty (and AvgFillPrice).

    Fills: call OnUpdate before OnFill for the same exchange event; a fill
    for an order the manager does not know is ignored. Distinct fills raise
    FilledQty to their sum and move the order to partially_filled or filled.

    Memory: final orders stay readable until they leave the history ring
    (the last CS_SGCTRADER_ORDER_HISTORY_SIZE final orders), then they are
    forgotten together with their fills. }
  TsgcTraderOrderManager = class
  private type
    TEntry = record
      Order: TsgcTraderOrder;
      PriorStatus: TsgcTraderOrderStatus;
      PendingSince: Int64;
      ExchangeTime: Int64;
      // ids the venue replaced (OnExchangeIdChanged), removed with the entry
      OldExchangeIds: TArray<string>;
    end;
  private
    FLock: TCriticalSection;
    FClock: TsgcTraderOrderClock;
    FEntries: TDictionary<string, TEntry>;
    FByClient: TDictionary<string, string>;
    FByExchange: TDictionary<string, string>;
    FOrderFills: TObjectDictionary<string, TList<TsgcTraderFill>>;
    FFills: TArray<TsgcTraderFill>;
    FFillNext: Integer;
    FFillCount: Integer;
    FHistory: TArray<string>;
    FHistoryNext: Integer;
    FHistoryCount: Integer;
    FVersion: Int64;
    FInvalidCount: Int64;
    FOnOrderChanged: TsgcTraderOrderChangedEvent;
    function DoNow: Int64;
    function DoFindKey(const aClientOrderId, aExchangeOrderId: string;
      out aKey: string): Integer;
    function DoMergeIds(const aKey: string; var aEntry: TEntry;
      const aClientOrderId, aExchangeOrderId: string): Boolean;
    procedure DoCommit(const aKey: string; const aOld, aNew: TEntry;
      var aChanged: TArray<TsgcTraderOrder>);
    procedure DoAddHistory(const aKey: string);
    procedure DoAddFill(const aFill: TsgcTraderFill);
    procedure DoRemoveEntry(const aKey: string);
    procedure DoInvalid;
    function DoApplyUpdate(const aUpdate: TsgcTraderOrder;
      var aChanged: TArray<TsgcTraderOrder>; out aKey: string): Boolean;
    procedure DoNotify(const aEvent: TsgcTraderOrderChangedEvent;
      const aChanged: TArray<TsgcTraderOrder>);
    function GetVersion: Int64;
    function GetInvalidCount: Int64;
    function GetOnOrderChanged: TsgcTraderOrderChangedEvent;
    procedure SetOnOrderChanged(const aValue: TsgcTraderOrderChangedEvent);
  public
    { aClock nil uses the system clock (UTC) }
    constructor Create(const aClock: TsgcTraderOrderClock = nil);
    destructor Destroy; override;
    { "sgct" + base36 of the clock ms (8 digits) + base36 of a per process
      counter, only [0-9a-z], never longer than aMaxLen (OKX 32, Binance
      36, Bybit 36). Raises EArgumentOutOfRangeException when aMaxLen < 16. }
    function NewClientOrderId(aMaxLen: Integer): string;
    { registers an order before it is sent: status pending_new, exchange id,
      fills and reject reason cleared. False when ClientOrderId is empty or
      already known. }
    function Submit(const aOrder: TsgcTraderOrder): Boolean;
    { pending_new -> new (also unknown -> new when the order was never
      acknowledged). A late ack after an update only binds the exchange id. }
    function OnAck(const aClientOrderId, aExchangeOrderId: string;
      aTime: Int64): Boolean;
    { order record from the exchange stream or a REST query; creates the
      entry when the order is not known (update before Submit, or an order
      placed outside this app). pending_new, pending_cancel and unknown are
      local states and are refused. While pending_cancel, a new or
      partially_filled update keeps pending_cancel and becomes the status
      that OnCancelRejected restores. A non zero Price or Qty of the update
      replaces the order values (a native amend the exchange confirmed)
      while the order is not final; a Qty below FilledQty is refused, a Qty
      equal to a non zero FilledQty moves the order to filled. }
    function OnUpdate(const aOrder: TsgcTraderOrder): Boolean;
    { pending_new -> rejected (also unknown -> rejected when the order was
      never acknowledged) }
    function OnReject(const aClientOrderId, aReason: string): Boolean;
    { new / partially_filled -> pending_cancel }
    function RequestCancel(const aClientOrderId: string): Boolean;
    { pending_cancel -> the status before RequestCancel }
    function OnCancelRejected(const aClientOrderId: string): Boolean;
    { a venue that replaces the order on amend (KuCoin spot modify keeps the
      client id and answers a new order id): binds aExchangeOrderId to the
      open order aClientOrderId through the normal commit. The old exchange
      id keeps resolving to the same order until the order leaves the
      history. False for an unknown or final order, or when the new id
      belongs to another order. }
    function OnExchangeIdChanged(const aClientOrderId, aExchangeOrderId
      : string): Boolean;
    { stores a fill of a known order (by client id, else exchange id),
      deduplicated by TradeId. False for a duplicate or an unknown order. }
    function OnFill(const aFill: TsgcTraderFill): Boolean;
    { orders in pending_new or pending_cancel for more than aTimeoutMs
      (local clock) move to unknown and are returned, so the engine can query
      them by client order id. Nothing is ever resent. }
    function CheckTimeouts(aNowMs: Int64;
      aTimeoutMs: Int64 = CS_SGCTRADER_ORDER_TIMEOUT_MS)
      : TArray<TsgcTraderOrder>;
    { applies a REST snapshot of the open orders (same rules as OnUpdate).
      When aComplete, every local non final order missing from the snapshot
      moves to unknown (never to canceled); all unknown orders missing from
      the snapshot are returned for a by-id query. }
    function Reconcile(const aOpenOrders: array of TsgcTraderOrder;
      aComplete: Boolean): TArray<TsgcTraderOrder>;
    { copy of the non final orders (unknown included), in no particular
      order }
    function OpenOrders: TArray<TsgcTraderOrder>;
    { final orders, newest first, at most aMax (aMax <= 0: all kept) }
    function History(aMax: Integer = 0): TArray<TsgcTraderOrder>;
    function TryGetByClientId(const aClientOrderId: string;
      out aOrder: TsgcTraderOrder): Boolean;
    function TryGetByExchangeId(const aExchangeOrderId: string;
      out aOrder: TsgcTraderOrder): Boolean;
    { fills of one order (by client id, else exchange id), oldest first }
    function OrderFills(const aClientOrderId: string;
      const aExchangeOrderId: string = ''): TArray<TsgcTraderFill>;
    { last fills of all orders, newest first, at most aMax (aMax <= 0: all
      kept, up to CS_SGCTRADER_ORDER_FILLS_SIZE) }
    function RecentFills(aMax: Integer = 0): TArray<TsgcTraderFill>;
    { incremented on every change }
    property Version: Int64 read GetVersion;
    { events ignored because they break the state machine }
    property InvalidCount: Int64 read GetInvalidCount;
    property OnOrderChanged: TsgcTraderOrderChangedEvent read GetOnOrderChanged
      write SetOnOrderChanged;
  end;

implementation

const
  CS_BASE36 = '0123456789abcdefghijklmnopqrstuvwxyz';
  CS_TIME_DIGITS = 8;
  CS_FOREIGN_KEY = #1;

var
  GsgcTraderOrderCounter: Int64 = 0;

function DoUtcNowMs: Int64;
begin
  Result := MilliSecondsBetween(TTimeZone.Local.ToUniversalTime(Now),
    UnixDateDelta);
end;

function DoBase36(aValue: UInt64; aMinLen: Integer): string;
begin
  Result := '';
  repeat
    Result := CS_BASE36[(aValue mod 36) + 1] + Result;
    aValue := aValue div 36;
  until aValue = 0;
  while Length(Result) < aMinLen do
    Result := '0' + Result;
end;

{ 0: local states, 1: new, 2: partially filled, 3: final }
function DoStatusRank(aStatus: TsgcTraderOrderStatus): Integer;
begin
  case aStatus of
    tosNew:
      Result := 1;
    tosPartiallyFilled:
      Result := 2;
    tosFilled, tosCanceled, tosRejected, tosExpired:
      Result := 3;
  else
    Result := 0;
  end;
end;

function DoSameEntry(const A, B: TsgcTraderOrderManager.TEntry): Boolean;
begin
  Result := (A.Order.Status = B.Order.Status) and
    (A.PriorStatus = B.PriorStatus) and (A.Order.FilledQty = B.Order.FilledQty)
    and (A.Order.AvgFillPrice = B.Order.AvgFillPrice) and
    (A.Order.Price = B.Order.Price) and (A.Order.Qty = B.Order.Qty) and
    (A.Order.ClientOrderId = B.Order.ClientOrderId) and
    (A.Order.ExchangeOrderId = B.Order.ExchangeOrderId) and
    (A.Order.RejectReason = B.Order.RejectReason) and
    (A.Order.UpdateTime = B.Order.UpdateTime) and
    (A.ExchangeTime = B.ExchangeTime) and (A.PendingSince = B.PendingSince);
end;

constructor TsgcTraderOrderManager.Create(const aClock: TsgcTraderOrderClock);
begin
  inherited Create;
  FLock := TCriticalSection.Create;
  FClock := aClock;
  FEntries := TDictionary<string, TEntry>.Create;
  FByClient := TDictionary<string, string>.Create;
  FByExchange := TDictionary<string, string>.Create;
  FOrderFills := TObjectDictionary < string, TList < TsgcTraderFill >>
    .Create([doOwnsValues]);
  SetLength(FFills, CS_SGCTRADER_ORDER_FILLS_SIZE);
  SetLength(FHistory, CS_SGCTRADER_ORDER_HISTORY_SIZE);
end;

destructor TsgcTraderOrderManager.Destroy;
begin
  FOrderFills.Free;
  FByExchange.Free;
  FByClient.Free;
  FEntries.Free;
  FLock.Free;
  inherited;
end;

function TsgcTraderOrderManager.DoNow: Int64;
begin
  if Assigned(FClock) then
    Result := FClock()
  else
    Result := DoUtcNowMs;
end;

procedure TsgcTraderOrderManager.DoInvalid;
begin
  Inc(FInvalidCount);
end;

{ 1 found, 0 not found, -1 the two ids belong to different orders }
function TsgcTraderOrderManager.DoFindKey(const aClientOrderId, aExchangeOrderId
  : string; out aKey: string): Integer;
var
  vClientKey, vExchangeKey: string;
begin
  aKey := '';
  vClientKey := '';
  vExchangeKey := '';
  if aClientOrderId <> '' then
    FByClient.TryGetValue(aClientOrderId, vClientKey);
  if aExchangeOrderId <> '' then
    FByExchange.TryGetValue(aExchangeOrderId, vExchangeKey);
  if (vClientKey <> '') and (vExchangeKey <> '') and (vClientKey <> vExchangeKey)
  then
    Exit(-1);
  if vClientKey <> '' then
    aKey := vClientKey
  else
    aKey := vExchangeKey;
  if aKey = '' then
    Result := 0
  else
    Result := 1;
end;

{ copies missing ids into aEntry; False when an id conflicts with the entry
  or with another order. The id maps are updated by DoCommit. }
function TsgcTraderOrderManager.DoMergeIds(const aKey: string;
  var aEntry: TEntry; const aClientOrderId, aExchangeOrderId: string): Boolean;
var
  vKey: string;
begin
  Result := False;
  if aClientOrderId <> '' then
  begin
    if aEntry.Order.ClientOrderId = '' then
    begin
      if FByClient.TryGetValue(aClientOrderId, vKey) and (vKey <> aKey) then
        Exit;
    end
    else if aEntry.Order.ClientOrderId <> aClientOrderId then
      Exit;
  end;
  if aExchangeOrderId <> '' then
  begin
    if aEntry.Order.ExchangeOrderId = '' then
    begin
      if FByExchange.TryGetValue(aExchangeOrderId, vKey) and (vKey <> aKey) then
        Exit;
    end
    else if aEntry.Order.ExchangeOrderId <> aExchangeOrderId then
      Exit;
  end;
  if aClientOrderId <> '' then
    aEntry.Order.ClientOrderId := aClientOrderId;
  if aExchangeOrderId <> '' then
    aEntry.Order.ExchangeOrderId := aExchangeOrderId;
  Result := True;
end;

procedure TsgcTraderOrderManager.DoCommit(const aKey: string;
  const aOld, aNew: TEntry; var aChanged: TArray<TsgcTraderOrder>);
begin
  if (aNew.Order.ClientOrderId <> '') and
    (aNew.Order.ClientOrderId <> aOld.Order.ClientOrderId) then
    FByClient.AddOrSetValue(aNew.Order.ClientOrderId, aKey);
  if (aNew.Order.ExchangeOrderId <> '') and
    (aNew.Order.ExchangeOrderId <> aOld.Order.ExchangeOrderId) then
    FByExchange.AddOrSetValue(aNew.Order.ExchangeOrderId, aKey);
  FEntries.AddOrSetValue(aKey, aNew);
  Inc(FVersion);
  aChanged := aChanged + [aNew.Order];
  if sgcTraderIsFinal(aNew.Order.Status) and
    not sgcTraderIsFinal(aOld.Order.Status) then
    DoAddHistory(aKey);
end;

procedure TsgcTraderOrderManager.DoAddHistory(const aKey: string);
begin
  if FHistoryCount = Length(FHistory) then
    DoRemoveEntry(FHistory[FHistoryNext])
  else
    Inc(FHistoryCount);
  FHistory[FHistoryNext] := aKey;
  FHistoryNext := (FHistoryNext + 1) mod Length(FHistory);
end;

procedure TsgcTraderOrderManager.DoAddFill(const aFill: TsgcTraderFill);
begin
  FFills[FFillNext] := aFill;
  FFillNext := (FFillNext + 1) mod Length(FFills);
  if FFillCount < Length(FFills) then
    Inc(FFillCount);
end;

procedure TsgcTraderOrderManager.DoRemoveEntry(const aKey: string);
var
  vEntry: TEntry;
  vKey, vOldId: string;
begin
  if not FEntries.TryGetValue(aKey, vEntry) then
    Exit;
  if (vEntry.Order.ClientOrderId <> '') and
    FByClient.TryGetValue(vEntry.Order.ClientOrderId, vKey) and (vKey = aKey)
  then
    FByClient.Remove(vEntry.Order.ClientOrderId);
  if (vEntry.Order.ExchangeOrderId <> '') and
    FByExchange.TryGetValue(vEntry.Order.ExchangeOrderId, vKey) and (vKey = aKey)
  then
    FByExchange.Remove(vEntry.Order.ExchangeOrderId);
  for vOldId in vEntry.OldExchangeIds do
    if FByExchange.TryGetValue(vOldId, vKey) and (vKey = aKey) then
      FByExchange.Remove(vOldId);
  FOrderFills.Remove(aKey);
  FEntries.Remove(aKey);
end;

function TsgcTraderOrderManager.DoApplyUpdate(const aUpdate: TsgcTraderOrder;
  var aChanged: TArray<TsgcTraderOrder>; out aKey: string): Boolean;
var
  vOld, vNew: TEntry;
  vCurrent, vStatus: TsgcTraderOrderStatus;
begin
  Result := False;
  aKey := '';
  if (aUpdate.Status in [tosPendingNew, tosPendingCancel, tosUnknown]) or
    ((aUpdate.ClientOrderId = '') and (aUpdate.ExchangeOrderId = '')) then
  begin
    DoInvalid;
    Exit;
  end;
  case DoFindKey(aUpdate.ClientOrderId, aUpdate.ExchangeOrderId, aKey) of
    - 1:
      begin
        DoInvalid;
        Exit;
      end;
    0:
      begin
        // not known: update before Submit, or an order placed elsewhere
        if aUpdate.ClientOrderId <> '' then
          aKey := aUpdate.ClientOrderId
        else
          aKey := CS_FOREIGN_KEY + aUpdate.ExchangeOrderId;
        if FEntries.ContainsKey(aKey) then
        begin
          aKey := '';
          DoInvalid;
          Exit;
        end;
        vOld := Default (TEntry);
        vNew := Default (TEntry);
        vNew.Order := aUpdate;
        vNew.ExchangeTime := aUpdate.UpdateTime;
        DoCommit(aKey, vOld, vNew, aChanged);
        Exit(True);
      end;
  end;
  vOld := FEntries[aKey];
  vNew := vOld;
  if not DoMergeIds(aKey, vNew, aUpdate.ClientOrderId, aUpdate.ExchangeOrderId)
  then
  begin
    DoInvalid;
    Exit;
  end;
  // stale: older exchange time or fewer fills
  if ((aUpdate.UpdateTime > 0) and (aUpdate.UpdateTime < vOld.ExchangeTime)) or
    (aUpdate.FilledQty < vOld.Order.FilledQty) then
  begin
    DoInvalid;
    Exit;
  end;
  if sgcTraderIsFinal(vOld.Order.Status) then
  begin
    // terminal: only a late fill correction is applied
    if aUpdate.FilledQty > vOld.Order.FilledQty then
    begin
      vNew.Order.FilledQty := aUpdate.FilledQty;
      if not aUpdate.AvgFillPrice.IsZero then
        vNew.Order.AvgFillPrice := aUpdate.AvgFillPrice;
    end
    else if aUpdate.Status <> vOld.Order.Status then
    begin
      DoInvalid;
      Exit;
    end;
  end
  else
  begin
    if vOld.Order.Status = tosPendingCancel then
      vCurrent := vOld.PriorStatus
    else
      vCurrent := vOld.Order.Status;
    if DoStatusRank(aUpdate.Status) < DoStatusRank(vCurrent) then
    begin
      DoInvalid;
      Exit;
    end;
    // native amend confirmed by the exchange: new quantity and price
    if not aUpdate.Qty.IsZero then
    begin
      // a venue rejects an amend below the filled quantity, never confirms it
      if aUpdate.Qty < aUpdate.FilledQty then
      begin
        DoInvalid;
        Exit;
      end;
      vNew.Order.Qty := aUpdate.Qty;
    end;
    if not aUpdate.Price.IsZero then
      vNew.Order.Price := aUpdate.Price;
    vNew.Order.FilledQty := aUpdate.FilledQty;
    if not aUpdate.AvgFillPrice.IsZero then
      vNew.Order.AvgFillPrice := aUpdate.AvgFillPrice;
    vStatus := aUpdate.Status;
    // confirmed quantity equal to the filled quantity: nothing left to fill
    if (vStatus in [tosNew, tosPartiallyFilled]) and not aUpdate.Qty.IsZero and
      (aUpdate.FilledQty.Sign > 0) and (aUpdate.Qty = aUpdate.FilledQty) then
      vStatus := tosFilled;
    if (vOld.Order.Status = tosPendingCancel) and
      (vStatus in [tosNew, tosPartiallyFilled]) then
      vNew.PriorStatus := vStatus
    else
    begin
      vNew.Order.Status := vStatus;
      vNew.PendingSince := 0;
    end;
    if (aUpdate.Status = tosRejected) and (aUpdate.RejectReason <> '') then
      vNew.Order.RejectReason := aUpdate.RejectReason;
  end;
  if aUpdate.UpdateTime > vNew.ExchangeTime then
    vNew.ExchangeTime := aUpdate.UpdateTime;
  // staleness is guarded by ExchangeTime: the record shows the newest event
  if aUpdate.UpdateTime > 0 then
    vNew.Order.UpdateTime := aUpdate.UpdateTime;
  if DoSameEntry(vOld, vNew) then
    Exit;
  DoCommit(aKey, vOld, vNew, aChanged);
  Result := True;
end;

procedure TsgcTraderOrderManager.DoNotify(const aEvent
  : TsgcTraderOrderChangedEvent; const aChanged: TArray<TsgcTraderOrder>);
var
  i: Integer;
begin
  if Assigned(aEvent) then
    for i := 0 to High(aChanged) do
      aEvent(Self, aChanged[i]);
end;

function TsgcTraderOrderManager.NewClientOrderId(aMaxLen: Integer): string;
var
  vMs, vCount: Int64;
  vTime: string;
  vAvail, i: Integer;
  vModulo: UInt64;
begin
  if aMaxLen < CS_SGCTRADER_ORDERID_MIN_LEN then
    raise EArgumentOutOfRangeException.CreateFmt
      ('client order id length %d is below the minimum %d',
      [aMaxLen, CS_SGCTRADER_ORDERID_MIN_LEN]);
  vMs := DoNow;
  if vMs < 0 then
    vMs := 0;
  vTime := DoBase36(UInt64(vMs), CS_TIME_DIGITS);
  vAvail := aMaxLen - Length(CS_SGCTRADER_ORDERID_PREFIX) - Length(vTime);
  if vAvail < 1 then
    raise EArgumentOutOfRangeException.CreateFmt
      ('client order id length %d is too short', [aMaxLen]);
  vCount := TInterlocked.Increment(GsgcTraderOrderCounter);
  // 13 base36 digits hold any positive Int64: no wrap needed
  if vAvail < 13 then
  begin
    vModulo := 1;
    for i := 1 to vAvail do
      vModulo := vModulo * 36;
    vCount := Int64(UInt64(vCount) mod vModulo);
  end;
  Result := CS_SGCTRADER_ORDERID_PREFIX + vTime + DoBase36(UInt64(vCount), 0);
end;

function TsgcTraderOrderManager.Submit(const aOrder: TsgcTraderOrder): Boolean;
var
  vOld, vNew: TEntry;
  vNow: Int64;
  vChanged: TArray<TsgcTraderOrder>;
  vEvent: TsgcTraderOrderChangedEvent;
begin
  Result := False;
  vChanged := nil;
  FLock.Enter;
  try
    vEvent := FOnOrderChanged;
    if (aOrder.ClientOrderId = '') or
      FByClient.ContainsKey(aOrder.ClientOrderId) or
      FEntries.ContainsKey(aOrder.ClientOrderId) then
      DoInvalid
    else
    begin
      vNow := DoNow;
      vOld := Default (TEntry);
      vNew := Default (TEntry);
      vNew.Order := aOrder;
      vNew.Order.ExchangeOrderId := '';
      vNew.Order.Status := tosPendingNew;
      vNew.Order.FilledQty := TsgcTraderDecimal.Zero;
      vNew.Order.AvgFillPrice := TsgcTraderDecimal.Zero;
      vNew.Order.RejectReason := '';
      if vNew.Order.CreateTime = 0 then
        vNew.Order.CreateTime := vNow;
      vNew.Order.UpdateTime := vNow;
      vNew.PendingSince := vNow;
      DoCommit(aOrder.ClientOrderId, vOld, vNew, vChanged);
      Result := True;
    end;
  finally
    FLock.Leave;
  end;
  DoNotify(vEvent, vChanged);
end;

function TsgcTraderOrderManager.OnAck(const aClientOrderId, aExchangeOrderId
  : string; aTime: Int64): Boolean;
var
  vKey: string;
  vOld, vNew: TEntry;
  vChanged: TArray<TsgcTraderOrder>;
  vEvent: TsgcTraderOrderChangedEvent;
begin
  Result := False;
  vChanged := nil;
  FLock.Enter;
  try
    vEvent := FOnOrderChanged;
    if (aClientOrderId = '') or not FByClient.TryGetValue(aClientOrderId, vKey)
    then
      DoInvalid
    else
    begin
      vOld := FEntries[vKey];
      vNew := vOld;
      if not DoMergeIds(vKey, vNew, '', aExchangeOrderId) then
        DoInvalid
      else if (vOld.Order.Status = tosPendingNew) or
        ((vOld.Order.Status = tosUnknown) and (vOld.PriorStatus = tosPendingNew))
      then
      begin
        vNew.Order.Status := tosNew;
        vNew.PendingSince := 0;
        if aTime > 0 then
          vNew.Order.UpdateTime := aTime;
        DoCommit(vKey, vOld, vNew, vChanged);
        Result := True;
      end
      else if (vOld.Order.Status <> tosRejected) and
        (vNew.Order.ExchangeOrderId <> vOld.Order.ExchangeOrderId) then
      begin
        // late ack after an update: only binds the exchange id (never to a rejected order)
        DoCommit(vKey, vOld, vNew, vChanged);
        Result := True;
      end
      else
        DoInvalid;
    end;
  finally
    FLock.Leave;
  end;
  DoNotify(vEvent, vChanged);
end;

function TsgcTraderOrderManager.OnUpdate(const aOrder: TsgcTraderOrder)
  : Boolean;
var
  vKey: string;
  vChanged: TArray<TsgcTraderOrder>;
  vEvent: TsgcTraderOrderChangedEvent;
begin
  vChanged := nil;
  FLock.Enter;
  try
    vEvent := FOnOrderChanged;
    Result := DoApplyUpdate(aOrder, vChanged, vKey);
  finally
    FLock.Leave;
  end;
  DoNotify(vEvent, vChanged);
end;

function TsgcTraderOrderManager.OnReject(const aClientOrderId,
  aReason: string): Boolean;
var
  vKey: string;
  vOld, vNew: TEntry;
  vChanged: TArray<TsgcTraderOrder>;
  vEvent: TsgcTraderOrderChangedEvent;
begin
  Result := False;
  vChanged := nil;
  FLock.Enter;
  try
    vEvent := FOnOrderChanged;
    if (aClientOrderId = '') or not FByClient.TryGetValue(aClientOrderId, vKey)
    then
      DoInvalid
    else
    begin
      vOld := FEntries[vKey];
      if (vOld.Order.Status = tosPendingNew) or
        ((vOld.Order.Status = tosUnknown) and (vOld.PriorStatus = tosPendingNew))
      then
      begin
        vNew := vOld;
        vNew.Order.Status := tosRejected;
        vNew.Order.RejectReason := aReason;
        vNew.Order.UpdateTime := DoNow;
        vNew.PendingSince := 0;
        DoCommit(vKey, vOld, vNew, vChanged);
        Result := True;
      end
      else
        DoInvalid;
    end;
  finally
    FLock.Leave;
  end;
  DoNotify(vEvent, vChanged);
end;

function TsgcTraderOrderManager.RequestCancel(const aClientOrderId
  : string): Boolean;
var
  vKey: string;
  vOld, vNew: TEntry;
  vChanged: TArray<TsgcTraderOrder>;
  vEvent: TsgcTraderOrderChangedEvent;
begin
  Result := False;
  vChanged := nil;
  FLock.Enter;
  try
    vEvent := FOnOrderChanged;
    if (aClientOrderId = '') or not FByClient.TryGetValue(aClientOrderId, vKey)
    then
      DoInvalid
    else
    begin
      vOld := FEntries[vKey];
      if vOld.Order.Status in [tosNew, tosPartiallyFilled] then
      begin
        vNew := vOld;
        vNew.PriorStatus := vOld.Order.Status;
        vNew.Order.Status := tosPendingCancel;
        vNew.PendingSince := DoNow;
        DoCommit(vKey, vOld, vNew, vChanged);
        Result := True;
      end
      else
        DoInvalid;
    end;
  finally
    FLock.Leave;
  end;
  DoNotify(vEvent, vChanged);
end;

function TsgcTraderOrderManager.OnCancelRejected(const aClientOrderId
  : string): Boolean;
var
  vKey: string;
  vOld, vNew: TEntry;
  vChanged: TArray<TsgcTraderOrder>;
  vEvent: TsgcTraderOrderChangedEvent;
begin
  Result := False;
  vChanged := nil;
  FLock.Enter;
  try
    vEvent := FOnOrderChanged;
    if (aClientOrderId = '') or not FByClient.TryGetValue(aClientOrderId, vKey)
    then
      DoInvalid
    else
    begin
      vOld := FEntries[vKey];
      if vOld.Order.Status = tosPendingCancel then
      begin
        vNew := vOld;
        vNew.Order.Status := vOld.PriorStatus;
        vNew.PendingSince := 0;
        DoCommit(vKey, vOld, vNew, vChanged);
        Result := True;
      end
      else
        DoInvalid;
    end;
  finally
    FLock.Leave;
  end;
  DoNotify(vEvent, vChanged);
end;

{ a venue that replaced the order on amend answered a new exchange id: the
  open order keeps its client id, the old exchange id stays mapped to it }
function TsgcTraderOrderManager.OnExchangeIdChanged(const aClientOrderId,
  aExchangeOrderId: string): Boolean;
var
  vKey, vOther: string;
  vOld, vNew: TEntry;
  vChanged: TArray<TsgcTraderOrder>;
  vEvent: TsgcTraderOrderChangedEvent;
begin
  Result := False;
  vChanged := nil;
  FLock.Enter;
  try
    vEvent := FOnOrderChanged;
    if (aClientOrderId = '') or (aExchangeOrderId = '') or
      not FByClient.TryGetValue(aClientOrderId, vKey) then
      DoInvalid
    else
    begin
      vOld := FEntries[vKey];
      if sgcTraderIsFinal(vOld.Order.Status) or
        (FByExchange.TryGetValue(aExchangeOrderId, vOther) and (vOther <> vKey))
      then
        DoInvalid
      else if vOld.Order.ExchangeOrderId = aExchangeOrderId then
        Result := True
      else
      begin
        vNew := vOld;
        if vOld.Order.ExchangeOrderId <> '' then
          vNew.OldExchangeIds := vOld.OldExchangeIds +
            [vOld.Order.ExchangeOrderId];
        vNew.Order.ExchangeOrderId := aExchangeOrderId;
        DoCommit(vKey, vOld, vNew, vChanged);
        Result := True;
      end;
    end;
  finally
    FLock.Leave;
  end;
  DoNotify(vEvent, vChanged);
end;

function TsgcTraderOrderManager.OnFill(const aFill: TsgcTraderFill): Boolean;
var
  vKey: string;
  vList: TList<TsgcTraderFill>;
  vSum: TsgcTraderDecimal;
  vOld, vNew: TEntry;
  i: Integer;
  vDuplicate: Boolean;
  vChanged: TArray<TsgcTraderOrder>;
  vEvent: TsgcTraderOrderChangedEvent;
begin
  Result := False;
  vChanged := nil;
  FLock.Enter;
  try
    vEvent := FOnOrderChanged;
    if (aFill.TradeId = '') or
      (DoFindKey(aFill.ClientOrderId, aFill.ExchangeOrderId, vKey) <> 1) then
      DoInvalid
    else
    begin
      if not FOrderFills.TryGetValue(vKey, vList) then
      begin
        vList := TList<TsgcTraderFill>.Create;
        FOrderFills.Add(vKey, vList);
      end;
      vDuplicate := False;
      for i := 0 to vList.Count - 1 do
        if vList[i].TradeId = aFill.TradeId then
        begin
          vDuplicate := True;
          Break;
        end;
      if not vDuplicate then
      begin
        vList.Add(aFill);
        DoAddFill(aFill);
        Inc(FVersion);
        Result := True;
        vSum := TsgcTraderDecimal.Zero;
        try
          for i := 0 to vList.Count - 1 do
            vSum := vSum + vList[i].Qty;
        except
          on EsgcTraderDecimal do
            vSum := TsgcTraderDecimal.Zero;
        end;
        vOld := FEntries[vKey];
        if vSum > vOld.Order.FilledQty then
        begin
          vNew := vOld;
          vNew.Order.FilledQty := vSum;
          if not sgcTraderIsFinal(vOld.Order.Status) then
          begin
            if (vOld.Order.Qty.Sign > 0) and (vSum >= vOld.Order.Qty) then
            begin
              vNew.Order.Status := tosFilled;
              vNew.PendingSince := 0;
            end
            else if vOld.Order.Status = tosPendingCancel then
              vNew.PriorStatus := tosPartiallyFilled
            else
            begin
              vNew.Order.Status := tosPartiallyFilled;
              vNew.PendingSince := 0;
            end;
          end;
          DoCommit(vKey, vOld, vNew, vChanged);
        end;
      end;
    end;
  finally
    FLock.Leave;
  end;
  DoNotify(vEvent, vChanged);
end;

function TsgcTraderOrderManager.CheckTimeouts(aNowMs: Int64; aTimeoutMs: Int64)
  : TArray<TsgcTraderOrder>;
var
  vPair: TPair<string, TEntry>;
  vKeys: TArray<string>;
  vKey: string;
  vOld, vNew: TEntry;
  vChanged: TArray<TsgcTraderOrder>;
  vEvent: TsgcTraderOrderChangedEvent;
begin
  Result := nil;
  vChanged := nil;
  vKeys := nil;
  FLock.Enter;
  try
    vEvent := FOnOrderChanged;
    for vPair in FEntries do
      if (vPair.Value.Order.Status in [tosPendingNew, tosPendingCancel]) and
        (aNowMs - vPair.Value.PendingSince > aTimeoutMs) then
        vKeys := vKeys + [vPair.Key];
    for vKey in vKeys do
    begin
      vOld := FEntries[vKey];
      vNew := vOld;
      if vOld.Order.Status = tosPendingNew then
        vNew.PriorStatus := tosPendingNew;
      vNew.Order.Status := tosUnknown;
      vNew.PendingSince := 0;
      DoCommit(vKey, vOld, vNew, vChanged);
      Result := Result + [vNew.Order];
    end;
  finally
    FLock.Leave;
  end;
  DoNotify(vEvent, vChanged);
end;

function TsgcTraderOrderManager.Reconcile(const aOpenOrders
  : array of TsgcTraderOrder; aComplete: Boolean): TArray<TsgcTraderOrder>;
var
  vMatched: TDictionary<string, Boolean>;
  vPair: TPair<string, TEntry>;
  vKeys: TArray<string>;
  vKey: string;
  vOld, vNew: TEntry;
  i: Integer;
  vChanged: TArray<TsgcTraderOrder>;
  vEvent: TsgcTraderOrderChangedEvent;
begin
  Result := nil;
  vChanged := nil;
  vKeys := nil;
  vMatched := TDictionary<string, Boolean>.Create;
  try
    FLock.Enter;
    try
      vEvent := FOnOrderChanged;
      for i := Low(aOpenOrders) to High(aOpenOrders) do
      begin
        DoApplyUpdate(aOpenOrders[i], vChanged, vKey);
        if vKey <> '' then
          vMatched.AddOrSetValue(vKey, True);
      end;
      if aComplete then
      begin
        for vPair in FEntries do
          if not sgcTraderIsFinal(vPair.Value.Order.Status) and
            not vMatched.ContainsKey(vPair.Key) then
            vKeys := vKeys + [vPair.Key];
        for vKey in vKeys do
        begin
          vOld := FEntries[vKey];
          vNew := vOld;
          if vOld.Order.Status <> tosUnknown then
          begin
            if vOld.Order.Status <> tosPendingCancel then
              vNew.PriorStatus := vOld.Order.Status;
            vNew.Order.Status := tosUnknown;
            vNew.PendingSince := 0;
            DoCommit(vKey, vOld, vNew, vChanged);
          end;
          Result := Result + [vNew.Order];
        end;
      end;
    finally
      FLock.Leave;
    end;
  finally
    vMatched.Free;
  end;
  DoNotify(vEvent, vChanged);
end;

function TsgcTraderOrderManager.OpenOrders: TArray<TsgcTraderOrder>;
var
  vPair: TPair<string, TEntry>;
begin
  Result := nil;
  FLock.Enter;
  try
    for vPair in FEntries do
      if not sgcTraderIsFinal(vPair.Value.Order.Status) then
        Result := Result + [vPair.Value.Order];
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderOrderManager.History(aMax: Integer): TArray<TsgcTraderOrder>;
var
  i, vCount, vIndex: Integer;
  vEntry: TEntry;
begin
  Result := nil;
  FLock.Enter;
  try
    vCount := FHistoryCount;
    if (aMax > 0) and (aMax < vCount) then
      vCount := aMax;
    for i := 0 to vCount - 1 do
    begin
      vIndex := (FHistoryNext - 1 - i + Length(FHistory)) mod Length(FHistory);
      if FEntries.TryGetValue(FHistory[vIndex], vEntry) then
        Result := Result + [vEntry.Order];
    end;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderOrderManager.TryGetByClientId(const aClientOrderId: string;
  out aOrder: TsgcTraderOrder): Boolean;
var
  vKey: string;
  vEntry: TEntry;
begin
  aOrder := Default (TsgcTraderOrder);
  Result := False;
  FLock.Enter;
  try
    if (aClientOrderId <> '') and FByClient.TryGetValue(aClientOrderId, vKey)
      and FEntries.TryGetValue(vKey, vEntry) then
    begin
      aOrder := vEntry.Order;
      Result := True;
    end;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderOrderManager.TryGetByExchangeId(const aExchangeOrderId
  : string; out aOrder: TsgcTraderOrder): Boolean;
var
  vKey: string;
  vEntry: TEntry;
begin
  aOrder := Default (TsgcTraderOrder);
  Result := False;
  FLock.Enter;
  try
    if (aExchangeOrderId <> '') and FByExchange.TryGetValue(aExchangeOrderId,
      vKey) and FEntries.TryGetValue(vKey, vEntry) then
    begin
      aOrder := vEntry.Order;
      Result := True;
    end;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderOrderManager.OrderFills(const aClientOrderId: string;
  const aExchangeOrderId: string): TArray<TsgcTraderFill>;
var
  vKey: string;
  vList: TList<TsgcTraderFill>;
begin
  Result := nil;
  FLock.Enter;
  try
    if (DoFindKey(aClientOrderId, aExchangeOrderId, vKey) = 1) and
      FOrderFills.TryGetValue(vKey, vList) then
      Result := vList.ToArray;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderOrderManager.RecentFills(aMax: Integer)
  : TArray<TsgcTraderFill>;
var
  i, vCount: Integer;
begin
  FLock.Enter;
  try
    vCount := FFillCount;
    if (aMax > 0) and (aMax < vCount) then
      vCount := aMax;
    SetLength(Result, vCount);
    for i := 0 to vCount - 1 do
      Result[i] := FFills[(FFillNext - 1 - i + Length(FFills))
        mod Length(FFills)];
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderOrderManager.GetVersion: Int64;
begin
  FLock.Enter;
  try
    Result := FVersion;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderOrderManager.GetInvalidCount: Int64;
begin
  FLock.Enter;
  try
    Result := FInvalidCount;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderOrderManager.GetOnOrderChanged: TsgcTraderOrderChangedEvent;
begin
  FLock.Enter;
  try
    Result := FOnOrderChanged;
  finally
    FLock.Leave;
  end;
end;

procedure TsgcTraderOrderManager.SetOnOrderChanged(const aValue
  : TsgcTraderOrderChangedEvent);
begin
  FLock.Enter;
  try
    FOnOrderChanged := aValue;
  finally
    FLock.Leave;
  end;
end;

end.
