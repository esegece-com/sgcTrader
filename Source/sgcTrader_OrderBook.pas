{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_OrderBook;

{$I sgcVer.inc}
{ Local order book of one broker + symbol, with exchange sequence validation.

  Prices and quantities are Int64 ticks/lots (TsgcTraderBookLevel); the
  adapter converts the wire strings with the instrument before calling the
  book. A level with QtyLots = 0 deletes that price.

  Threads:
  - ApplySnapshot, ApplyDelta, ResetForResync: the writer (broker engine
  thread). They take the write lock, so a second writer is safe too, but
  sequence validation assumes the calls arrive in stream order.
  - GetTop, GetGrouped, BestBid, BestAsk, Spread, Mid, IsValid and the read
  only properties: any thread (UI frame tick, paper broker). They take the
  read lock and copy.
  - MaxBuffer and OnNeedResync: set them before the first Apply call.
  - OnNeedResync runs on the writer thread, outside the lock, once per
  transition to bsOutOfSync. The handler may call ResetForResync or
  ApplySnapshot directly.

  A wrong book is never reported as valid: on a gap, a crossed book or
  invalid data the levels are cleared, State becomes bsOutOfSync and only a
  new snapshot (or ResetForResync) brings it back. }

interface

uses
  System.SysUtils, System.Classes, System.SyncObjs, System.DateUtils,
  System.Generics.Defaults, System.Generics.Collections,
  // sgc
  sgcTrader_Types;

type
  TsgcTraderBookState = (bsEmpty, bsBuffering, bsSynced, bsOutOfSync);

  { bspNone: no sequence validation (paper broker, tests).
    bspBinanceSpot, bspBinanceFutures: diffs buffered until the REST snapshot.
    bspBybit, bspOKX: snapshot pushed on the stream (IsSnapshot).
    bspKrakenV2: snapshot pushed on the stream, no sequence; updates apply
    in arrival order, then the book is cut to Depth and the CRC32 of the top
    ChecksumDepth levels is verified (see TsgcTraderBookSeqInfo).
    bspGate: Gate Order Book V2 (obu), snapshot pushed on the stream
    (IsSnapshot, LastId = u); an update is continuous when FirstId (U) =
    the last id + 1 (LastId = u), otherwise a gap; then the book is cut to
    Depth.
    bspDeribit: snapshot pushed on the stream (IsSnapshot, LastId =
    change_id); an update is continuous when PrevSeq (prev_change_id) = the
    last id, otherwise a gap.
    bspBitget: Bitget UTA books, snapshot pushed on the stream (IsSnapshot,
    LastId = seq); an update carries PrevSeq = pseq and LastId = seq. The
    first update after the snapshot is valid when pseq <= the snapshot
    seq <= seq (an older one is ignored), every later one when pseq = the
    last seq; pseq = 0 on an update is a reset. Then the book is cut to
    Depth (maxDepth). No checksum. }
  TsgcTraderBookSeqPolicy = (bspNone, bspBinanceSpot, bspBinanceFutures,
    bspBybit, bspOKX, bspKrakenV2, bspGate, bspDeribit, bspBitget);

  { Sequence fields as the venues send them; unused ones stay zero.
    Binance: FirstId = U, LastId = u, PrevLastId = pu (futures).
    Bybit: LastId = u. OKX: Seq = seqId, PrevSeq = prevSeqId.
    EventTime: exchange time in ms UTC epoch, 0 when unknown. }
  TsgcTraderBookSeqInfo = record
    FirstId: Int64;
    LastId: Int64;
    PrevLastId: Int64;
    Seq: Int64;
    PrevSeq: Int64;
    IsSnapshot: Boolean;
    EventTime: Int64;
    { bspKrakenV2 only. Depth: levels kept per side after the message (the
      venue sends no delete for a level that falls out of the subscribed
      depth), 0 keeps all. Checksum: unsigned CRC32 sent by the venue,
      verified when HasChecksum and the three numbers below are positive:
      the top ChecksumDepth asks (best first) then bids (best first), each
      as the decimal digits of PriceTicks * ChecksumPriceScale followed by
      those of QtyLots * ChecksumQtyScale. A mismatch is a resync. }
    Depth: Integer;
    Checksum: Cardinal;
    HasChecksum: Boolean;
    ChecksumDepth: Integer;
    ChecksumPriceScale: Int64;
    ChecksumQtyScale: Int64;
  end;

  TsgcTraderBookLevels = TArray<TsgcTraderBookLevel>;

  { Returns the current time in ms UTC epoch. }
  TsgcTraderBookClock = TFunc<Int64>;

  TsgcTraderBookResyncEvent = procedure(Sender: TObject; const aReason: string)
    of object;

  TsgcTraderOrderBook = class
  private type
    TBufferedDelta = record
      Bids: TsgcTraderBookLevels;
      Asks: TsgcTraderBookLevels;
      Info: TsgcTraderBookSeqInfo;
    end;
  private
    FLock: TLightweightMREW;
    FPolicy: TsgcTraderBookSeqPolicy;
    FClock: TsgcTraderBookClock;
    FState: TsgcTraderBookState;
    // both sides are sorted ascending by key with the best level at the end,
    // so the churn near the top of the book moves few elements.
    // bids: key = price; asks: key = -price.
    FBids: TsgcTraderBookLevels;
    FBidCount: Integer;
    FAsks: TsgcTraderBookLevels;
    FAskCount: Integer;
    FBuffer: TArray<TBufferedDelta>;
    FBufferCount: Integer;
    FMaxBuffer: Integer;
    FLastId: Int64;
    FFirstApplied: Boolean;
    FVersion: Int64;
    FLastUpdateTime: Int64;
    FLastApplyTime: Int64;
    FResyncCount: Int64;
    FPendingReason: string;
    FOnNeedResync: TsgcTraderBookResyncEvent;
    function GetState: TsgcTraderBookState;
    function GetVersion: Int64;
    function GetLastId: Int64;
    function GetLastUpdateTime: Int64;
    function GetLastApplyTime: Int64;
    function GetResyncCount: Int64;
    function GetBidCount: Integer;
    function GetAskCount: Integer;
    function GetBufferedCount: Integer;
    function GetMaxBuffer: Integer;
    procedure SetMaxBuffer(const aValue: Integer);
    function DoLoadSide(const aLevels: array of TsgcTraderBookLevel;
      aNegate: Boolean; var aArray: TsgcTraderBookLevels;
      out aCount: Integer): Boolean;
    function DoUpdateSide(const aLevels: array of TsgcTraderBookLevel;
      aNegate: Boolean; var aArray: TsgcTraderBookLevels;
      var aCount: Integer): Boolean;
    function DoIsCrossed: Boolean;
    function DoIsStreamSnapshot(const aInfo: TsgcTraderBookSeqInfo): Boolean;
    function DoSnapshotSeq(const aInfo: TsgcTraderBookSeqInfo): Int64;
    procedure DoSetOutOfSync(const aReason: string);
    procedure DoSnapshot(const aBids, aAsks: array of TsgcTraderBookLevel;
      aSeq, aEventTime: Int64);
    procedure DoBuffer(const aBids, aAsks: array of TsgcTraderBookLevel;
      const aInfo: TsgcTraderBookSeqInfo);
    procedure DoSequenced(const aBids, aAsks: array of TsgcTraderBookLevel;
      const aInfo: TsgcTraderBookSeqInfo);
    procedure DoApply(const aBids, aAsks: array of TsgcTraderBookLevel;
      const aInfo: TsgcTraderBookSeqInfo);
    procedure DoDelta(const aBids, aAsks: array of TsgcTraderBookLevel;
      const aInfo: TsgcTraderBookSeqInfo);
    procedure DoNeedResync(const aReason: string);
    function DoTopCrc32(aDepth: Integer; aPriceScale, aQtyScale: Int64)
      : Cardinal;
    procedure DoVerifyTop(const aInfo: TsgcTraderBookSeqInfo);
  public
    constructor Create(aPolicy: TsgcTraderBookSeqPolicy;
      const aClock: TsgcTraderBookClock = nil);
    // writer thread
    procedure ApplySnapshot(const aBids, aAsks: array of TsgcTraderBookLevel;
      aSeq: Int64; aEventTime: Int64 = 0);
    procedure ApplyDelta(const aBids, aAsks: array of TsgcTraderBookLevel;
      const aSeqInfo: TsgcTraderBookSeqInfo);
    procedure ResetForResync;
    // any thread. All return False (and empty results) unless bsSynced.
    // aDepth <= 0 returns every level. Bids descending, asks ascending.
    function GetTop(aDepth: Integer; out aBids, aAsks: TsgcTraderBookLevels;
      out aVersion: Int64): Boolean;
    // buckets of aGroupTicks ticks: bids floor, asks ceil; aDepth buckets.
    function GetGrouped(aDepth: Integer; aGroupTicks: Int64;
      out aBids, aAsks: TsgcTraderBookLevels): Boolean;
    function BestBid(out aLevel: TsgcTraderBookLevel): Boolean;
    function BestAsk(out aLevel: TsgcTraderBookLevel): Boolean;
    function Spread(out aTicks: Int64): Boolean;
    // (best bid + best ask) / 2 in ticks, for display only.
    function Mid(out aMidTicks: Double): Boolean;
    function IsValid: Boolean;
    property Policy: TsgcTraderBookSeqPolicy read FPolicy;
    property State: TsgcTraderBookState read GetState;
    property Version: Int64 read GetVersion;
    property LastId: Int64 read GetLastId;
    property LastUpdateTime: Int64 read GetLastUpdateTime;
    property LastApplyTime: Int64 read GetLastApplyTime;
    property ResyncCount: Int64 read GetResyncCount;
    property BidCount: Integer read GetBidCount;
    property AskCount: Integer read GetAskCount;
    property BufferedCount: Integer read GetBufferedCount;
    property MaxBuffer: Integer read GetMaxBuffer write SetMaxBuffer;
    property OnNeedResync: TsgcTraderBookResyncEvent read FOnNeedResync
      write FOnNeedResync;
  end;

const
  CS_SGC_TRADER_BOOK_MAX_BUFFER = 10000;

  { IEEE CRC32 (zlib, unsigned) of the characters of S as bytes (ASCII) }
function sgcTraderBookCrc32(const S: string): Cardinal;

implementation

const
  CS_REASON_GAP = 'sequence gap';
  CS_REASON_RESET = 'sequence reset';
  CS_REASON_CROSSED = 'crossed book';
  CS_REASON_INVALID = 'invalid data';
  CS_REASON_OVERFLOW = 'buffer overflow';
  CS_REASON_CHECKSUM = 'checksum mismatch';

type
  TsgcTraderBookLevelArray = array [0 .. MaxInt div 32] of TsgcTraderBookLevel;
  PsgcTraderBookLevelArray = ^TsgcTraderBookLevelArray;

procedure DoCrcByte(var aCrc: Cardinal; aByte: Byte); inline;
var
  k: Integer;
begin
  aCrc := aCrc xor aByte;
  for k := 0 to 7 do
    if (aCrc and 1) <> 0 then
      aCrc := (aCrc shr 1) xor $EDB88320
    else
      aCrc := aCrc shr 1;
end;

// the decimal digits of aValue, nothing for 0 (its leading zeros stripped)
procedure DoCrcDigits(var aCrc: Cardinal; aValue: Int64);
var
  vDigits: array [0 .. 19] of Byte;
  n: Integer;
begin
  n := 0;
  while aValue > 0 do
  begin
    vDigits[n] := Byte(Ord('0') + aValue mod 10);
    aValue := aValue div 10;
    Inc(n);
  end;
  while n > 0 do
  begin
    Dec(n);
    DoCrcByte(aCrc, vDigits[n]);
  end;
end;

function sgcTraderBookCrc32(const S: string): Cardinal;
var
  i: Integer;
begin
  Result := $FFFFFFFF;
  for i := 1 to Length(S) do
    DoCrcByte(Result, Byte(Ord(S[i])));
  Result := not Result;
end;

function sgcTraderBookDefaultClock: TsgcTraderBookClock;
var
  vBase: Int64;
  vTick: UInt64;
begin
  // wall clock read once, then a monotonic tick: cheap on every apply.
  vBase := Round((TTimeZone.Local.ToUniversalTime(Now) - UnixDateDelta) *
    MSecsPerDay);
  vTick := TThread.GetTickCount64;
  Result := function: Int64
    begin
      Result := vBase + Int64(TThread.GetTickCount64 - vTick);
    end;
end;

constructor TsgcTraderOrderBook.Create(aPolicy: TsgcTraderBookSeqPolicy;
  const aClock: TsgcTraderBookClock = nil);
begin
  inherited Create;
  FPolicy := aPolicy;
  if Assigned(aClock) then
    FClock := aClock
  else
    FClock := sgcTraderBookDefaultClock();
  FState := bsEmpty;
  FMaxBuffer := CS_SGC_TRADER_BOOK_MAX_BUFFER;
end;

function TsgcTraderOrderBook.GetState: TsgcTraderBookState;
begin
  FLock.BeginRead;
  try
    Result := FState;
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderOrderBook.GetVersion: Int64;
begin
  FLock.BeginRead;
  try
    Result := FVersion;
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderOrderBook.GetLastId: Int64;
begin
  FLock.BeginRead;
  try
    Result := FLastId;
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderOrderBook.GetLastUpdateTime: Int64;
begin
  FLock.BeginRead;
  try
    Result := FLastUpdateTime;
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderOrderBook.GetLastApplyTime: Int64;
begin
  FLock.BeginRead;
  try
    Result := FLastApplyTime;
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderOrderBook.GetResyncCount: Int64;
begin
  FLock.BeginRead;
  try
    Result := FResyncCount;
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderOrderBook.GetBidCount: Integer;
begin
  FLock.BeginRead;
  try
    Result := FBidCount;
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderOrderBook.GetAskCount: Integer;
begin
  FLock.BeginRead;
  try
    Result := FAskCount;
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderOrderBook.GetBufferedCount: Integer;
begin
  FLock.BeginRead;
  try
    Result := FBufferCount;
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderOrderBook.GetMaxBuffer: Integer;
begin
  FLock.BeginRead;
  try
    Result := FMaxBuffer;
  finally
    FLock.EndRead;
  end;
end;

procedure TsgcTraderOrderBook.SetMaxBuffer(const aValue: Integer);
begin
  FLock.BeginWrite;
  try
    if aValue < 1 then
      FMaxBuffer := 1
    else
      FMaxBuffer := aValue;
  finally
    FLock.EndWrite;
  end;
end;

function TsgcTraderOrderBook.DoLoadSide(const aLevels
  : array of TsgcTraderBookLevel; aNegate: Boolean;
  var aArray: TsgcTraderBookLevels; out aCount: Integer): Boolean;
var
  i, j: Integer;
  vSorted: Boolean;
  vTemp: TsgcTraderBookLevel;
begin
  Result := False;
  aCount := 0;
  if Length(aArray) < Length(aLevels) then
    SetLength(aArray, Length(aLevels));
  for i := 0 to High(aLevels) do
  begin
    if (aLevels[i].PriceTicks <= 0) or (aLevels[i].QtyLots < 0) then
      Exit;
    if aLevels[i].QtyLots = 0 then
      Continue;
    if aNegate then
      aArray[aCount].PriceTicks := -aLevels[i].PriceTicks
    else
      aArray[aCount].PriceTicks := aLevels[i].PriceTicks;
    aArray[aCount].QtyLots := aLevels[i].QtyLots;
    Inc(aCount);
  end;
  if aCount < 2 then
    Exit(True);
  // venues send the best level first, which is descending by key here
  vSorted := True;
  for i := 1 to aCount - 1 do
    if aArray[i].PriceTicks >= aArray[i - 1].PriceTicks then
    begin
      vSorted := False;
      Break;
    end;
  if vSorted then
  begin
    i := 0;
    j := aCount - 1;
    while i < j do
    begin
      vTemp := aArray[i];
      aArray[i] := aArray[j];
      aArray[j] := vTemp;
      Inc(i);
      Dec(j);
    end;
  end
  else
    TArray.Sort<TsgcTraderBookLevel>(aArray,
      TComparer<TsgcTraderBookLevel>.Construct(
      function(const aLeft, aRight: TsgcTraderBookLevel): Integer
      begin
        if aLeft.PriceTicks < aRight.PriceTicks then
          Result := -1
        else if aLeft.PriceTicks > aRight.PriceTicks then
          Result := 1
        else
          Result := 0;
      end), 0, aCount);
  // strictly ascending: a duplicated price is invalid data
  for i := 1 to aCount - 1 do
    if aArray[i].PriceTicks <= aArray[i - 1].PriceTicks then
      Exit;
  Result := True;
end;

function TsgcTraderOrderBook.DoUpdateSide(const aLevels
  : array of TsgcTraderBookLevel; aNegate: Boolean;
var aArray: TsgcTraderBookLevels; var aCount: Integer): Boolean;
var
  i, vCount, vLo, vHi, vPos: Integer;
  vKey, vQty: Int64;
  vItems: PsgcTraderBookLevelArray;
begin
  Result := False;
  vCount := aCount;
  vItems := PsgcTraderBookLevelArray(Pointer(aArray));
  for i := 0 to High(aLevels) do
  begin
    vQty := aLevels[i].QtyLots;
    if (aLevels[i].PriceTicks <= 0) or (vQty < 0) then
    begin
      aCount := vCount;
      Exit;
    end;
    if aNegate then
      vKey := -aLevels[i].PriceTicks
    else
      vKey := aLevels[i].PriceTicks;
    // lower bound: first index whose key >= vKey. Branchless binary
    // search: a fixed number of steps and no mispredicted jumps.
    vPos := 0;
    if vCount > 0 then
    begin
      vLo := vCount;
      while vLo > 1 do
      begin
        vHi := vLo shr 1;
        Inc(vPos, vHi and -Ord(vItems[vPos + vHi].PriceTicks < vKey));
        Dec(vLo, vHi);
      end;
      Inc(vPos, Ord(vItems[vPos].PriceTicks < vKey));
    end;
    if (vPos < vCount) and (vItems[vPos].PriceTicks = vKey) then
    begin
      if vQty = 0 then
      begin
        Dec(vCount);
        if vPos < vCount then
          Move(vItems[vPos + 1], vItems[vPos],
            (vCount - vPos) * SizeOf(TsgcTraderBookLevel));
      end
      else
        vItems[vPos].QtyLots := vQty;
    end
    else if vQty <> 0 then
    begin
      if vCount = Length(aArray) then
      begin
        aCount := vCount; // SetLength is the only call that can raise
        if vCount < 16 then
          SetLength(aArray, 16)
        else
          SetLength(aArray, vCount * 2);
        vItems := PsgcTraderBookLevelArray(Pointer(aArray));
      end;
      if vPos < vCount then
        Move(vItems[vPos], vItems[vPos + 1],
          (vCount - vPos) * SizeOf(TsgcTraderBookLevel));
      vItems[vPos].PriceTicks := vKey;
      vItems[vPos].QtyLots := vQty;
      Inc(vCount);
    end;
    // a delete of a price that is not in the book is normal: ignored
  end;
  aCount := vCount;
  Result := True;
end;

function TsgcTraderOrderBook.DoIsCrossed: Boolean;
begin
  Result := (FBidCount > 0) and (FAskCount > 0) and
    (FBids[FBidCount - 1].PriceTicks >= -FAsks[FAskCount - 1].PriceTicks);
end;

function TsgcTraderOrderBook.DoIsStreamSnapshot(const aInfo
  : TsgcTraderBookSeqInfo): Boolean;
begin
  Result := aInfo.IsSnapshot;
  // Bybit: u = 1 is a snapshot sent after a service restart
  if (not Result) and (FPolicy = bspBybit) then
    Result := aInfo.LastId = 1;
end;

function TsgcTraderOrderBook.DoSnapshotSeq(const aInfo
  : TsgcTraderBookSeqInfo): Int64;
begin
  if FPolicy = bspOKX then
    Result := aInfo.Seq
  else
    Result := aInfo.LastId;
end;

procedure TsgcTraderOrderBook.DoSetOutOfSync(const aReason: string);
begin
  if FState = bsOutOfSync then
    Exit;
  FState := bsOutOfSync;
  FBidCount := 0;
  FAskCount := 0;
  FBuffer := nil;
  FBufferCount := 0;
  FFirstApplied := False;
  Inc(FResyncCount);
  Inc(FVersion);
  FPendingReason := aReason;
end;

procedure TsgcTraderOrderBook.DoSnapshot(const aBids,
  aAsks: array of TsgcTraderBookLevel; aSeq, aEventTime: Int64);
var
  i, vCount: Integer;
  vBuffer: TArray<TBufferedDelta>;
begin
  vBuffer := FBuffer;
  vCount := FBufferCount;
  FBuffer := nil;
  FBufferCount := 0;
  if not(DoLoadSide(aBids, False, FBids, FBidCount) and DoLoadSide(aAsks, True,
    FAsks, FAskCount)) then
  begin
    FState := bsSynced; // so the transition fires
    DoSetOutOfSync(CS_REASON_INVALID);
    Exit;
  end;
  FState := bsSynced;
  if DoIsCrossed then
  begin
    DoSetOutOfSync(CS_REASON_CROSSED);
    Exit;
  end;
  FLastId := aSeq;
  FFirstApplied := False;
  Inc(FVersion);
  FLastApplyTime := FClock();
  if aEventTime > 0 then
    FLastUpdateTime := aEventTime;
  // Binance: replay the diffs buffered before the snapshot
  for i := 0 to vCount - 1 do
  begin
    if FState <> bsSynced then
      Break;
    DoSequenced(vBuffer[i].Bids, vBuffer[i].Asks, vBuffer[i].Info);
  end;
end;

procedure TsgcTraderOrderBook.DoBuffer(const aBids,
  aAsks: array of TsgcTraderBookLevel; const aInfo: TsgcTraderBookSeqInfo);
begin
  if FBufferCount >= FMaxBuffer then
  begin
    DoSetOutOfSync(CS_REASON_OVERFLOW);
    Exit;
  end;
  FState := bsBuffering;
  if FBufferCount = Length(FBuffer) then
  begin
    if FBufferCount < 64 then
      SetLength(FBuffer, 64)
    else
      SetLength(FBuffer, FBufferCount * 2);
  end;
  SetLength(FBuffer[FBufferCount].Bids, Length(aBids));
  if Length(aBids) > 0 then
    Move(aBids[0], FBuffer[FBufferCount].Bids[0],
      Length(aBids) * SizeOf(TsgcTraderBookLevel));
  SetLength(FBuffer[FBufferCount].Asks, Length(aAsks));
  if Length(aAsks) > 0 then
    Move(aAsks[0], FBuffer[FBufferCount].Asks[0],
      Length(aAsks) * SizeOf(TsgcTraderBookLevel));
  FBuffer[FBufferCount].Info := aInfo;
  Inc(FBufferCount);
end;

procedure TsgcTraderOrderBook.DoSequenced(const aBids,
  aAsks: array of TsgcTraderBookLevel; const aInfo: TsgcTraderBookSeqInfo);
begin
  // called only while bsSynced
  case FPolicy of
    bspBinanceSpot:
      begin
        if aInfo.FirstId > aInfo.LastId then
        begin
          DoSetOutOfSync(CS_REASON_INVALID);
          Exit;
        end;
        // u <= local update id: already in the book, ignore
        if aInfo.LastId <= FLastId then
          Exit;
        // U > local update id + 1: events were missed
        if aInfo.FirstId > FLastId + 1 then
        begin
          DoSetOutOfSync(CS_REASON_GAP);
          Exit;
        end;
      end;
    bspBinanceFutures:
      begin
        if aInfo.FirstId > aInfo.LastId then
        begin
          DoSetOutOfSync(CS_REASON_INVALID);
          Exit;
        end;
        if not FFirstApplied then
        begin
          // drop u < lastUpdateId; first event: U <= lastUpdateId <= u
          if aInfo.LastId < FLastId then
            Exit;
          if aInfo.FirstId > FLastId then
          begin
            DoSetOutOfSync(CS_REASON_GAP);
            Exit;
          end;
        end
        else if aInfo.PrevLastId <> FLastId then
        begin
          // pu must equal the previous event u
          DoSetOutOfSync(CS_REASON_GAP);
          Exit;
        end;
      end;
    bspBybit:
      if aInfo.LastId <> FLastId + 1 then
      begin
        DoSetOutOfSync(CS_REASON_GAP);
        Exit;
      end;
    bspGate:
      begin
        if (aInfo.FirstId <= 0) or (aInfo.FirstId > aInfo.LastId) then
        begin
          DoSetOutOfSync(CS_REASON_INVALID);
          Exit;
        end;
        // U must be the last applied u + 1
        if aInfo.FirstId <> FLastId + 1 then
        begin
          DoSetOutOfSync(CS_REASON_GAP);
          Exit;
        end;
      end;
    bspOKX:
      begin
        if aInfo.PrevSeq <> FLastId then
        begin
          DoSetOutOfSync(CS_REASON_GAP);
          Exit;
        end;
        // PrevSeq = Seq: no change but valid; a lower Seq is a reset
        if aInfo.Seq < aInfo.PrevSeq then
        begin
          DoSetOutOfSync(CS_REASON_RESET);
          Exit;
        end;
      end;
    bspDeribit:
      // snapshot on the stream (LastId = change_id); every change must
      // carry prev_change_id equal to the change_id applied before
      if aInfo.PrevSeq <> FLastId then
      begin
        DoSetOutOfSync(CS_REASON_GAP);
        Exit;
      end;
    bspBitget:
      begin
        // pseq 0 on an update: the venue reset the book
        if aInfo.PrevSeq <= 0 then
        begin
          DoSetOutOfSync(CS_REASON_RESET);
          Exit;
        end;
        if aInfo.PrevSeq > aInfo.LastId then
        begin
          DoSetOutOfSync(CS_REASON_INVALID);
          Exit;
        end;
        if not FFirstApplied then
        begin
          // first update after the snapshot: pseq <= snapshot seq <= seq
          if aInfo.LastId < FLastId then
            Exit;
          if aInfo.PrevSeq > FLastId then
          begin
            DoSetOutOfSync(CS_REASON_GAP);
            Exit;
          end;
        end
        else if aInfo.PrevSeq <> FLastId then
        begin
          // pseq must equal the seq of the push before
          DoSetOutOfSync(CS_REASON_GAP);
          Exit;
        end;
      end;
  end;
  DoApply(aBids, aAsks, aInfo);
end;

procedure TsgcTraderOrderBook.DoApply(const aBids,
  aAsks: array of TsgcTraderBookLevel; const aInfo: TsgcTraderBookSeqInfo);
begin
  if not(DoUpdateSide(aBids, False, FBids, FBidCount) and DoUpdateSide(aAsks,
    True, FAsks, FAskCount)) then
  begin
    DoSetOutOfSync(CS_REASON_INVALID);
    Exit;
  end;
  if DoIsCrossed then
  begin
    DoSetOutOfSync(CS_REASON_CROSSED);
    Exit;
  end;
  case FPolicy of
    bspOKX:
      FLastId := aInfo.Seq;
    bspNone:
      if aInfo.LastId <> 0 then
        FLastId := aInfo.LastId;
  else
    FLastId := aInfo.LastId;
  end;
  FFirstApplied := True;
  if Length(aBids) + Length(aAsks) > 0 then
    Inc(FVersion);
  FLastApplyTime := FClock();
  if aInfo.EventTime > 0 then
    FLastUpdateTime := aInfo.EventTime;
end;

procedure TsgcTraderOrderBook.DoDelta(const aBids,
  aAsks: array of TsgcTraderBookLevel; const aInfo: TsgcTraderBookSeqInfo);
begin
  if DoIsStreamSnapshot(aInfo) then
  begin
    DoSnapshot(aBids, aAsks, DoSnapshotSeq(aInfo), aInfo.EventTime);
    Exit;
  end;
  case FState of
    bsEmpty, bsBuffering:
      case FPolicy of
        bspBinanceSpot, bspBinanceFutures:
          DoBuffer(aBids, aAsks, aInfo);
        bspNone:
          begin
            FState := bsSynced;
            DoApply(aBids, aAsks, aInfo);
          end;
        // Bybit, OKX: the snapshot comes on the stream, ignore until then
      end;
    bsSynced:
      DoSequenced(aBids, aAsks, aInfo);
    // bsOutOfSync: ignored until a new snapshot
  end;
end;

function TsgcTraderOrderBook.DoTopCrc32(aDepth: Integer;
aPriceScale, aQtyScale: Int64): Cardinal;
var
  i, vLast: Integer;
begin
  Result := $FFFFFFFF;
  // both sides keep the best level at the end; ask keys are -price
  vLast := FAskCount - aDepth;
  if vLast < 0 then
    vLast := 0;
  for i := FAskCount - 1 downto vLast do
  begin
    DoCrcDigits(Result, -FAsks[i].PriceTicks * aPriceScale);
    DoCrcDigits(Result, FAsks[i].QtyLots * aQtyScale);
  end;
  vLast := FBidCount - aDepth;
  if vLast < 0 then
    vLast := 0;
  for i := FBidCount - 1 downto vLast do
  begin
    DoCrcDigits(Result, FBids[i].PriceTicks * aPriceScale);
    DoCrcDigits(Result, FBids[i].QtyLots * aQtyScale);
  end;
  Result := not Result;
end;

procedure TsgcTraderOrderBook.DoVerifyTop(const aInfo: TsgcTraderBookSeqInfo);
begin
  // bspKrakenV2, bspGate, after a message was applied: cut to the
  // subscribed depth
  if (aInfo.Depth > 0) and (FBidCount > aInfo.Depth) then
  begin
    Move(FBids[FBidCount - aInfo.Depth], FBids[0],
      aInfo.Depth * SizeOf(TsgcTraderBookLevel));
    FBidCount := aInfo.Depth;
  end;
  if (aInfo.Depth > 0) and (FAskCount > aInfo.Depth) then
  begin
    Move(FAsks[FAskCount - aInfo.Depth], FAsks[0],
      aInfo.Depth * SizeOf(TsgcTraderBookLevel));
    FAskCount := aInfo.Depth;
  end;
  if aInfo.HasChecksum and (aInfo.ChecksumDepth > 0) and
    (aInfo.ChecksumPriceScale > 0) and (aInfo.ChecksumQtyScale > 0) and
    (DoTopCrc32(aInfo.ChecksumDepth, aInfo.ChecksumPriceScale,
    aInfo.ChecksumQtyScale) <> aInfo.Checksum) then
    DoSetOutOfSync(CS_REASON_CHECKSUM);
end;

procedure TsgcTraderOrderBook.DoNeedResync(const aReason: string);
begin
  if Assigned(FOnNeedResync) then
    FOnNeedResync(Self, aReason);
end;

procedure TsgcTraderOrderBook.ApplySnapshot(const aBids,
  aAsks: array of TsgcTraderBookLevel; aSeq: Int64; aEventTime: Int64 = 0);
var
  vReason: string;
begin
  FLock.BeginWrite;
  try
    FPendingReason := '';
    DoSnapshot(aBids, aAsks, aSeq, aEventTime);
    vReason := FPendingReason;
    FPendingReason := '';
  finally
    FLock.EndWrite;
  end;
  if vReason <> '' then
    DoNeedResync(vReason);
end;

procedure TsgcTraderOrderBook.ApplyDelta(const aBids,
  aAsks: array of TsgcTraderBookLevel; const aSeqInfo: TsgcTraderBookSeqInfo);
var
  vReason: string;
begin
  FLock.BeginWrite;
  try
    FPendingReason := '';
    DoDelta(aBids, aAsks, aSeqInfo);
    if (FPolicy in [bspKrakenV2, bspGate, bspBitget]) and (FState = bsSynced)
    then
      DoVerifyTop(aSeqInfo);
    vReason := FPendingReason;
    FPendingReason := '';
  finally
    FLock.EndWrite;
  end;
  if vReason <> '' then
    DoNeedResync(vReason);
end;

procedure TsgcTraderOrderBook.ResetForResync;
begin
  FLock.BeginWrite;
  try
    FBidCount := 0;
    FAskCount := 0;
    FBuffer := nil;
    FBufferCount := 0;
    FLastId := 0;
    FFirstApplied := False;
    if FPolicy in [bspBinanceSpot, bspBinanceFutures] then
      FState := bsBuffering
    else
      FState := bsEmpty;
    Inc(FVersion);
  finally
    FLock.EndWrite;
  end;
end;

function TsgcTraderOrderBook.GetTop(aDepth: Integer;
out aBids, aAsks: TsgcTraderBookLevels; out aVersion: Int64): Boolean;
var
  i, n: Integer;
begin
  aBids := nil;
  aAsks := nil;
  FLock.BeginRead;
  try
    aVersion := FVersion;
    Result := FState = bsSynced;
    if not Result then
      Exit;
    n := FBidCount;
    if (aDepth > 0) and (aDepth < n) then
      n := aDepth;
    SetLength(aBids, n);
    for i := 0 to n - 1 do
      aBids[i] := FBids[FBidCount - 1 - i];
    n := FAskCount;
    if (aDepth > 0) and (aDepth < n) then
      n := aDepth;
    SetLength(aAsks, n);
    for i := 0 to n - 1 do
    begin
      aAsks[i].PriceTicks := -FAsks[FAskCount - 1 - i].PriceTicks;
      aAsks[i].QtyLots := FAsks[FAskCount - 1 - i].QtyLots;
    end;
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderOrderBook.GetGrouped(aDepth: Integer; aGroupTicks: Int64;
out aBids, aAsks: TsgcTraderBookLevels): Boolean;
var
  i, n, vMax: Integer;
  vPrice, vBucket: Int64;
begin
  aBids := nil;
  aAsks := nil;
  if aGroupTicks < 1 then
    aGroupTicks := 1;
  FLock.BeginRead;
  try
    Result := FState = bsSynced;
    if not Result then
      Exit;
    // bids: best first, bucket = floor(price / N) * N
    vMax := FBidCount;
    if (aDepth > 0) and (aDepth < vMax) then
      vMax := aDepth;
    SetLength(aBids, vMax);
    n := 0;
    for i := FBidCount - 1 downto 0 do
    begin
      vPrice := FBids[i].PriceTicks;
      vBucket := (vPrice div aGroupTicks) * aGroupTicks;
      if (n > 0) and (aBids[n - 1].PriceTicks = vBucket) then
        aBids[n - 1].QtyLots := aBids[n - 1].QtyLots + FBids[i].QtyLots
      else
      begin
        if n = vMax then
          Break;
        aBids[n].PriceTicks := vBucket;
        aBids[n].QtyLots := FBids[i].QtyLots;
        Inc(n);
      end;
    end;
    SetLength(aBids, n);
    // asks: best first, bucket = ceil(price / N) * N
    vMax := FAskCount;
    if (aDepth > 0) and (aDepth < vMax) then
      vMax := aDepth;
    SetLength(aAsks, vMax);
    n := 0;
    for i := FAskCount - 1 downto 0 do
    begin
      vPrice := -FAsks[i].PriceTicks;
      vBucket := vPrice div aGroupTicks;
      if vPrice mod aGroupTicks <> 0 then
        Inc(vBucket);
      vBucket := vBucket * aGroupTicks;
      if (n > 0) and (aAsks[n - 1].PriceTicks = vBucket) then
        aAsks[n - 1].QtyLots := aAsks[n - 1].QtyLots + FAsks[i].QtyLots
      else
      begin
        if n = vMax then
          Break;
        aAsks[n].PriceTicks := vBucket;
        aAsks[n].QtyLots := FAsks[i].QtyLots;
        Inc(n);
      end;
    end;
    SetLength(aAsks, n);
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderOrderBook.BestBid(out aLevel: TsgcTraderBookLevel): Boolean;
begin
  aLevel := Default (TsgcTraderBookLevel);
  FLock.BeginRead;
  try
    Result := (FState = bsSynced) and (FBidCount > 0);
    if Result then
      aLevel := FBids[FBidCount - 1];
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderOrderBook.BestAsk(out aLevel: TsgcTraderBookLevel): Boolean;
begin
  aLevel := Default (TsgcTraderBookLevel);
  FLock.BeginRead;
  try
    Result := (FState = bsSynced) and (FAskCount > 0);
    if Result then
    begin
      aLevel.PriceTicks := -FAsks[FAskCount - 1].PriceTicks;
      aLevel.QtyLots := FAsks[FAskCount - 1].QtyLots;
    end;
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderOrderBook.Spread(out aTicks: Int64): Boolean;
begin
  aTicks := 0;
  FLock.BeginRead;
  try
    Result := (FState = bsSynced) and (FBidCount > 0) and (FAskCount > 0);
    if Result then
      aTicks := -FAsks[FAskCount - 1].PriceTicks - FBids[FBidCount - 1]
        .PriceTicks;
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderOrderBook.Mid(out aMidTicks: Double): Boolean;
begin
  aMidTicks := 0;
  FLock.BeginRead;
  try
    Result := (FState = bsSynced) and (FBidCount > 0) and (FAskCount > 0);
    if Result then
      aMidTicks := (FBids[FBidCount - 1].PriceTicks - FAsks[FAskCount - 1]
        .PriceTicks) / 2;
  finally
    FLock.EndRead;
  end;
end;

function TsgcTraderOrderBook.IsValid: Boolean;
begin
  FLock.BeginRead;
  try
    Result := FState = bsSynced;
  finally
    FLock.EndRead;
  end;
end;

end.
