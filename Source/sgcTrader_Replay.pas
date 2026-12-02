{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Replay;

{$I sgcVer.inc}
// Recording of live exchange traffic and replay into the engine, used for
// deterministic tests, performance benchmarks and bug reproduction.
//
// File format: JSON Lines, UTF-8 without BOM, LF line ends, one object per
// line.
// - The first line of every file is the header
// {"sgcTraderReplay":1,"start":<ms>}.
// - Every message is {"t":<recv ms>,"c":"<channel>","m":"<raw>"}.
// - When the recorder had to drop messages because its queue was full, a
// gap marker {"sgcTraderReplay":1,"dropped":<n>} is written where the n
// messages are missing, so a replay knows the recording is incomplete.
// Strings are JSON escaped: quote, backslash, CR, LF and TAB use the short
// forms, the other control characters and unpaired surrogates use \uXXXX,
// everything else is written as UTF-8, so any UTF-16 string round trips
// exactly.
// With rotation the recording continues in <name>.1<ext>, <name>.2<ext> and
// so on (rec.jsonl, rec.1.jsonl, rec.2.jsonl), each file with its own
// header.

interface

uses
  System.SysUtils, System.Classes, System.SyncObjs;

type
  EsgcTraderReplay = class(Exception);

  TsgcTraderReplayRecord = record
    RecvMs: Int64;
    Channel: string;
    Raw: string;
  end;

  { Records messages to a replay file without blocking the caller.

    Add stores the message in a bounded lock free ring (one compare and
    exchange to claim a slot, no lock, no wait) and returns; one writer
    thread moves them out in batches, then escapes, encodes and writes them
    in order. When the ring
    is full the message is dropped, DroppedCount is incremented, Truncated
    becomes True and a gap marker is written at that position of the file.

    Thread safety: Add, DroppedCount and Truncated may be called from any
    thread. Open, Close and Destroy are called by the owner thread, never
    concurrently with each other, and the recorder must not be destroyed
    while other threads may still call Add. Add while the recorder is
    closed is ignored; an Add that races with Close may be left out of the
    file. The time source gives the "start" value of each header; it is
    called on the owner thread for the first file and on the writer thread
    for rotated files. }
  TsgcTraderRecorder = class
  private type
    TSlot = record
      Seq: Int64;
      RecvMs: Int64;
      GapBefore: Int64;
      Channel: string;
      Raw: string;
    end;

    TWriter = class(TThread)
    private
      FOwner: TsgcTraderRecorder;
      FStream: TFileStream;
      FFileName: string;
      FMaxBytes: Int64;
      FPart: Integer;
      FOut: TBytes;
      FOutLen: Integer;
      FLine: TBytes;
      FLineLen: Integer;
      FFileBytes: Int64;
      FFileRecords: Int64;
      FError: string;
      FBatch: TArray<TSlot>;
      FHead: Integer;
      FLocalCount: Integer;
      procedure Drain;
      procedure Grow;
      procedure WriteChunk;
      procedure FlushOut;
      procedure OutAddAscii(const aText: string);
      procedure LineEnsure(aCount: Integer);
      procedure LineAddAscii(const aText: string);
      procedure LineAddInt(aValue: Int64);
      procedure LineAddJsonString(const aText: string);
      procedure LineAppend;
      procedure Rotate;
      procedure WriteHeader;
      procedure WriteGap(aCount: Int64);
      procedure WriteSlot(const aSlot: TSlot);
    protected
      procedure Execute; override;
    public
      constructor Create(aOwner: TsgcTraderRecorder; aStream: TFileStream;
        const aFileName: string; aMaxBytes: Int64);
      destructor Destroy; override;
    end;
  private
    // producers: claimed with a compare and exchange
    FEnqueuePos: Int64;
    // read only while open, keeps the two positions apart
    FSlots: TArray<TSlot>;
    FCapacity: Integer;
    FWake: TEvent;
    FTimeSource: TFunc<Int64>;
    FWriter: TWriter;
    // consumer: the writer thread, or the owner while no writer runs
    FDequeuePos: Int64;
    FWaiting: Integer;
    FActive: Boolean;
    FStopping: Boolean;
    FTruncated: Boolean;
    FDropped: Int64;
    FPendingGap: Int64;
    function TakeSlot: Integer;
    procedure ReleaseSlot(aIndex: Integer);
    function DoClose: string;
    function GetDroppedCount: Int64;
    function GetTruncated: Boolean;
  public
    { aCapacity: ring slots, the messages waiting for the writer (the writer
      holds at most as many more while it writes them). aTimeSource: Int64 ms
      UTC epoch, nil uses the system clock. }
    constructor Create(aCapacity: Integer = 100000;
      const aTimeSource: TFunc<Int64> = nil);
    destructor Destroy; override;
    { Creates aFileName (replacing it) and starts the writer thread. Stale
      rotated parts of an earlier recording with the same name are deleted.
      aMaxBytes > 0 rotates to the next part before a message that would
      make the current file larger than aMaxBytes; 0 disables rotation. }
    procedure Open(const aFileName: string; aMaxBytes: Int64 = 0);
    { Writes every queued message, flushes, closes the file and joins the
      writer thread. Raises EsgcTraderReplay when the writer failed. }
    procedure Close;
    procedure Add(const aChannel: string; aRecvMs: Int64; const aRaw: string);
    property Capacity: Integer read FCapacity;
    property DroppedCount: Int64 read GetDroppedCount;
    property Truncated: Boolean read GetTruncated;
  end;

  { Reads a replay file as a stream (the file is never loaded whole). Open
    validates the header and raises EsgcTraderReplay when the file is not a
    version 1 replay file. Malformed lines are skipped and counted. Rotated
    parts (<name>.1<ext>, <name>.2<ext>, ...) are followed in order when
    the first file is opened.

    Step mode: Next returns the records one by one, with no threads.
    Timed mode: Play delivers the records on its own thread, waiting the
    recorded time deltas divided by aSpeed (0 = as fast as possible).
    Pause, Resume and Stop control it; Stop returns within a few ms unless
    aOnRecord is still running. A record read but not delivered because of
    Stop is kept and is the first one returned by the next Next or Play.
    OnFinished is invoked on the playback thread when the end of the
    recording is reached (not after Stop).

    Thread safety: Open, Close, Next, Play, Stop, Pause and Resume are called
    by the owner thread; Stop, Pause and Resume may also be called from
    aOnRecord. aOnRecord and OnFinished run on the playback thread and must
    not wait for the owner thread (use TThread.Queue, not Synchronize, when
    the owner may call Stop). The statistics may be read from any thread.
    Position is the number of records delivered. Count is the total number
    of records of the recording; its first read scans every file once with
    its own file handles and the value is kept until the next Open. }
  TsgcTraderPlayer = class
  private type
    TReader = class
    private
      FFileName: string;
      FPart: Integer;
      FStream: TFileStream;
      FBuf: TBytes;
      FBufPos: Integer;
      FBufLen: Integer;
      FLine: TBytes;
      FMalformed: Int64;
      FDropped: Int64;
      FTruncated: Boolean;
      function OpenPart(const aFileName: string; aFirst: Boolean): Boolean;
      function ReadLine(out aData: PByte; out aLen: Integer): Boolean;
    public
      constructor Create(const aFileName: string);
      destructor Destroy; override;
      function Next(out aRecord: TsgcTraderReplayRecord): Boolean;
    end;

    TPlayThread = class(TThread)
    private
      FOwner: TsgcTraderPlayer;
    protected
      procedure Execute; override;
    public
      constructor Create(aOwner: TsgcTraderPlayer);
    end;
  private
    FLock: TCriticalSection;
    FCountLock: TCriticalSection;
    FWake: TEvent;
    FFileName: string;
    FReader: TReader;
    FPending: TsgcTraderReplayRecord;
    FHasPending: Boolean;
    FThread: TPlayThread;
    FPlayThreadId: TThreadID;
    FPlaying: Boolean;
    FPaused: Boolean;
    FStopRequested: Boolean;
    FSpeed: Double;
    FOnRecord: TProc<TsgcTraderReplayRecord>;
    FPlayFinished: TProc;
    FOnFinished: TProc;
    FPosition: Int64;
    FMalformed: Int64;
    FDropped: Int64;
    FTruncated: Boolean;
    FCount: Int64;
    FCountKnown: Boolean;
    function Fetch(out aRecord: TsgcTraderReplayRecord): Boolean;
    function IsPlayThread: Boolean;
    procedure JoinFinished;
    function WaitWhilePaused(var aBaseMs: Double): Boolean;
    procedure PlayLoop;
    function GetCount: Int64;
    function GetDroppedCount: Int64;
    function GetMalformedCount: Int64;
    function GetPaused: Boolean;
    function GetPlaying: Boolean;
    function GetPosition: Int64;
    function GetTruncated: Boolean;
  public
    constructor Create;
    destructor Destroy; override;
    procedure Open(const aFileName: string);
    procedure Close;
    function Next(out aRecord: TsgcTraderReplayRecord): Boolean;
    procedure Play(aSpeed: Double;
      const aOnRecord: TProc<TsgcTraderReplayRecord>);
    procedure Pause;
    procedure Resume;
    procedure Stop;
    property Count: Int64 read GetCount;
    property DroppedCount: Int64 read GetDroppedCount;
    property MalformedCount: Int64 read GetMalformedCount;
    property Paused: Boolean read GetPaused;
    property Playing: Boolean read GetPlaying;
    property Position: Int64 read GetPosition;
    property Truncated: Boolean read GetTruncated;
    property OnFinished: TProc read FOnFinished write FOnFinished;
  end;

implementation

uses
  System.Math, System.DateUtils, System.Diagnostics;

const
  cOutSize = 256 * 1024;
  cReadSize = 256 * 1024;
  cHexDigits: array [0 .. 15] of Byte = (48, 49, 50, 51, 52, 53, 54, 55, 56, 57,
    65, 66, 67, 68, 69, 70);

type
  TsgcReplayLineKind = (rlkRecord, rlkHeader, rlkGap, rlkMalformed);
  TsgcReplayKey = (rkUnknown, rkT, rkC, rkM, rkVersion, rkStart, rkDropped);
  TsgcReplayKeys = set of TsgcReplayKey;

function sgcReplayAtomicRead(var aValue: Int64): Int64; inline;
begin
{$IFDEF CPU64BITS}
  Result := aValue;
{$ELSE}
  Result := TInterlocked.Read(aValue);
{$ENDIF}
end;

function sgcReplayUtcNowMs: Int64;
begin
  Result := Round((TTimeZone.Local.ToUniversalTime(Now) - UnixDateDelta) *
    MSecsPerDay);
end;

function sgcReplayTickMs: Double;
begin
  Result := TStopwatch.GetTimeStamp * 1000.0 / TStopwatch.Frequency;
end;

function sgcReplayPartName(const aFileName: string; aPart: Integer): string;
var
  vExt: string;
begin
  if aPart <= 0 then
    Exit(aFileName);
  vExt := ExtractFileExt(aFileName);
  Result := Copy(aFileName, 1, Length(aFileName) - Length(vExt)) + '.' +
    IntToStr(aPart) + vExt;
end;

{ parser }

procedure sgcReplaySkipWs(P: PByte; L: Integer; var I: Integer);
begin
  while (I < L) and (P[I] in [9, 13, 32]) do
    Inc(I);
end;

function sgcReplayParseInt(P: PByte; L: Integer; var I: Integer;
  out aValue: Int64): Boolean;
var
  vNeg: Boolean;
  vU: UInt64;
  vD: Cardinal;
  vStart: Integer;
begin
  Result := False;
  aValue := 0;
  vNeg := (I < L) and (P[I] = Ord('-'));
  if vNeg then
    Inc(I);
  vStart := I;
  vU := 0;
  while (I < L) and (P[I] >= Ord('0')) and (P[I] <= Ord('9')) do
  begin
    vD := P[I] - Ord('0');
    if vU > (High(UInt64) - vD) div 10 then
      Exit;
    vU := vU * 10 + vD;
    Inc(I);
  end;
  if I = vStart then
    Exit;
  // a fraction or an exponent is not an integer
  if (I < L) and (P[I] in [Ord('.'), Ord('e'), Ord('E')]) then
    Exit;
  if vNeg then
  begin
    if vU > UInt64(High(Int64)) + 1 then
      Exit;
    if vU = 0 then
      aValue := 0
    else
      aValue := -Int64(vU - 1) - 1;
  end
  else
  begin
    if vU > UInt64(High(Int64)) then
      Exit;
    aValue := Int64(vU);
  end;
  Result := True;
end;

function sgcReplayHexValue(aByte: Byte): Integer;
begin
  case aByte of
    Ord('0') .. Ord('9'):
      Result := aByte - Ord('0');
    Ord('A') .. Ord('F'):
      Result := aByte - Ord('A') + 10;
    Ord('a') .. Ord('f'):
      Result := aByte - Ord('a') + 10;
  else
    Result := -1;
  end;
end;

{ I is the position of the opening quote; on success it is moved after the
  closing quote. Strict JSON: raw control characters, unknown escapes and
  invalid UTF-8 (overlong forms, encoded surrogates, truncated sequences)
  are rejected. }
function sgcReplayParseString(P: PByte; L: Integer; var I: Integer;
  out aValue: string): Boolean;
var
  vEnd, vN, k, vHex, vCode: Integer;
  vDst: PChar;
  b, b1, b2, b3: Byte;
  vCp: Cardinal;
begin
  Result := False;
  aValue := '';
  if (I >= L) or (P[I] <> Ord('"')) then
    Exit;
  Inc(I);
  vEnd := I;
  while True do
  begin
    if vEnd >= L then
      Exit;
    b := P[vEnd];
    if b = Ord('"') then
      Break;
    if b < $20 then
      Exit;
    if b = Ord('\') then
      Inc(vEnd, 2)
    else
      Inc(vEnd);
  end;
  // UTF-16 units never exceed the encoded bytes
  SetLength(aValue, vEnd - I);
  vDst := PChar(aValue);
  vN := 0;
  while I < vEnd do
  begin
    b := P[I];
    if b = Ord('\') then
    begin
      Inc(I);
      case P[I] of
        Ord('"'):
          vDst[vN] := '"';
        Ord('\'):
          vDst[vN] := '\';
        Ord('/'):
          vDst[vN] := '/';
        Ord('b'):
          vDst[vN] := #8;
        Ord('f'):
          vDst[vN] := #12;
        Ord('n'):
          vDst[vN] := #10;
        Ord('r'):
          vDst[vN] := #13;
        Ord('t'):
          vDst[vN] := #9;
        Ord('u'):
          begin
            if I + 4 >= vEnd then
              Exit;
            vCode := 0;
            for k := 1 to 4 do
            begin
              vHex := sgcReplayHexValue(P[I + k]);
              if vHex < 0 then
                Exit;
              vCode := (vCode shl 4) or vHex;
            end;
            vDst[vN] := Char(vCode);
            Inc(I, 4);
          end;
      else
        Exit;
      end;
      Inc(vN);
      Inc(I);
    end
    else if b < $80 then
    begin
      vDst[vN] := Char(b);
      Inc(vN);
      Inc(I);
    end
    else if (b >= $C2) and (b <= $DF) then
    begin
      if I + 1 >= vEnd then
        Exit;
      b1 := P[I + 1];
      if (b1 and $C0) <> $80 then
        Exit;
      vDst[vN] := Char(((b and $1F) shl 6) or (b1 and $3F));
      Inc(vN);
      Inc(I, 2);
    end
    else if (b >= $E0) and (b <= $EF) then
    begin
      if I + 2 >= vEnd then
        Exit;
      b1 := P[I + 1];
      b2 := P[I + 2];
      if ((b1 and $C0) <> $80) or ((b2 and $C0) <> $80) then
        Exit;
      if (b = $E0) and (b1 < $A0) then
        Exit;
      if (b = $ED) and (b1 > $9F) then
        Exit;
      vDst[vN] := Char(((b and $0F) shl 12) or ((b1 and $3F) shl 6) or
        (b2 and $3F));
      Inc(vN);
      Inc(I, 3);
    end
    else if (b >= $F0) and (b <= $F4) then
    begin
      if I + 3 >= vEnd then
        Exit;
      b1 := P[I + 1];
      b2 := P[I + 2];
      b3 := P[I + 3];
      if ((b1 and $C0) <> $80) or ((b2 and $C0) <> $80) or ((b3 and $C0) <> $80)
      then
        Exit;
      if (b = $F0) and (b1 < $90) then
        Exit;
      if (b = $F4) and (b1 > $8F) then
        Exit;
      vCp := ((Cardinal(b) and $07) shl 18) or ((Cardinal(b1) and $3F) shl 12)
        or ((Cardinal(b2) and $3F) shl 6) or (Cardinal(b3) and $3F);
      Dec(vCp, $10000);
      vDst[vN] := Char($D800 + (vCp shr 10));
      vDst[vN + 1] := Char($DC00 + (vCp and $3FF));
      Inc(vN, 2);
      Inc(I, 4);
    end
    else
      Exit;
  end;
  SetLength(aValue, vN);
  I := vEnd + 1;
  Result := True;
end;

function sgcReplaySameKey(P: PByte; aStart, aLen: Integer;
  const aKey: string): Boolean;
var
  I: Integer;
begin
  Result := aLen = Length(aKey);
  if Result then
    for I := 0 to aLen - 1 do
      if P[aStart + I] <> Ord(aKey[I + 1]) then
        Exit(False);
end;

function sgcReplayScanKey(P: PByte; L: Integer; var I: Integer;
  out aKey: TsgcReplayKey): Boolean;
var
  vStart: Integer;
  vEscaped: Boolean;
begin
  Result := False;
  aKey := rkUnknown;
  if (I >= L) or (P[I] <> Ord('"')) then
    Exit;
  Inc(I);
  vStart := I;
  vEscaped := False;
  while True do
  begin
    if I >= L then
      Exit;
    if P[I] = Ord('"') then
      Break;
    if P[I] < $20 then
      Exit;
    if P[I] = Ord('\') then
    begin
      vEscaped := True;
      Inc(I, 2);
    end
    else
      Inc(I);
  end;
  if not vEscaped then
  begin
    if sgcReplaySameKey(P, vStart, I - vStart, 't') then
      aKey := rkT
    else if sgcReplaySameKey(P, vStart, I - vStart, 'c') then
      aKey := rkC
    else if sgcReplaySameKey(P, vStart, I - vStart, 'm') then
      aKey := rkM
    else if sgcReplaySameKey(P, vStart, I - vStart, 'sgcTraderReplay') then
      aKey := rkVersion
    else if sgcReplaySameKey(P, vStart, I - vStart, 'start') then
      aKey := rkStart
    else if sgcReplaySameKey(P, vStart, I - vStart, 'dropped') then
      aKey := rkDropped;
  end;
  Inc(I);
  Result := True;
end;

// skips a string, number, true, false or null value
function sgcReplaySkipValue(P: PByte; L: Integer; var I: Integer): Boolean;
var
  vStart: Integer;
  vDummy: string;
begin
  Result := False;
  if I >= L then
    Exit;
  case P[I] of
    Ord('"'):
      Result := sgcReplayParseString(P, L, I, vDummy);
    Ord('-'), Ord('0') .. Ord('9'):
      begin
        vStart := I;
        while (I < L) and (P[I] in [Ord('+'), Ord('-'), Ord('.'),
          Ord('0') .. Ord('9'), Ord('e'), Ord('E')]) do
          Inc(I);
        Result := I > vStart;
      end;
    Ord('t'):
      begin
        Result := sgcReplaySameKey(P, I, Min(4, L - I), 'true');
        Inc(I, 4);
      end;
    Ord('f'):
      begin
        Result := sgcReplaySameKey(P, I, Min(5, L - I), 'false');
        Inc(I, 5);
      end;
    Ord('n'):
      begin
        Result := sgcReplaySameKey(P, I, Min(4, L - I), 'null');
        Inc(I, 4);
      end;
  end;
end;

{ Parses one line. Records fill aRecord; a header returns its version in
  aVersion and "start" in aValue; a gap marker returns its version and
  "dropped" in aValue. }
function sgcReplayParseLine(P: PByte; L: Integer;
  var aRecord: TsgcTraderReplayRecord; out aVersion, aValue: Int64)
  : TsgcReplayLineKind;
var
  I: Integer;
  vKey: TsgcReplayKey;
  vHas: TsgcReplayKeys;
  vOk: Boolean;
begin
  Result := rlkMalformed;
  aVersion := 0;
  aValue := 0;
  vHas := [];
  I := 0;
  sgcReplaySkipWs(P, L, I);
  if (I >= L) or (P[I] <> Ord('{')) then
    Exit;
  Inc(I);
  sgcReplaySkipWs(P, L, I);
  while True do
  begin
    if not sgcReplayScanKey(P, L, I, vKey) then
      Exit;
    sgcReplaySkipWs(P, L, I);
    if (I >= L) or (P[I] <> Ord(':')) then
      Exit;
    Inc(I);
    sgcReplaySkipWs(P, L, I);
    if vKey <> rkUnknown then
    begin
      if vKey in vHas then
        Exit;
      Include(vHas, vKey);
    end;
    case vKey of
      rkT:
        vOk := sgcReplayParseInt(P, L, I, aRecord.RecvMs);
      rkC:
        vOk := sgcReplayParseString(P, L, I, aRecord.Channel);
      rkM:
        vOk := sgcReplayParseString(P, L, I, aRecord.Raw);
      rkVersion:
        vOk := sgcReplayParseInt(P, L, I, aVersion);
      rkStart, rkDropped:
        vOk := sgcReplayParseInt(P, L, I, aValue);
    else
      vOk := sgcReplaySkipValue(P, L, I);
    end;
    if not vOk then
      Exit;
    sgcReplaySkipWs(P, L, I);
    if I >= L then
      Exit;
    if P[I] = Ord(',') then
    begin
      Inc(I);
      sgcReplaySkipWs(P, L, I);
    end
    else if P[I] = Ord('}') then
    begin
      Inc(I);
      Break;
    end
    else
      Exit;
  end;
  sgcReplaySkipWs(P, L, I);
  if I <> L then
    Exit;
  if vHas = [rkT, rkC, rkM] then
    Result := rlkRecord
  else if vHas = [rkVersion, rkStart] then
    Result := rlkHeader
  else if (vHas = [rkVersion, rkDropped]) and (aValue >= 0) then
    Result := rlkGap;
end;

{ TsgcTraderRecorder.TWriter }

constructor TsgcTraderRecorder.TWriter.Create(aOwner: TsgcTraderRecorder;
  aStream: TFileStream; const aFileName: string; aMaxBytes: Int64);
begin
  // owned from the first statement, so a failing constructor frees it
  FStream := aStream;
  inherited Create(False);
  FOwner := aOwner;
  FFileName := aFileName;
  FMaxBytes := aMaxBytes;
  SetLength(FOut, cOutSize);
  SetLength(FLine, 4096);
  // drains bursts of the socket threads before the ring fills up
  Priority := tpHigher;
  // the thread starts after the constructor, so this runs on the owner
  WriteHeader;
end;

destructor TsgcTraderRecorder.TWriter.Destroy;
begin
  inherited;
  FreeAndNil(FStream);
end;

{ The writer keeps its own FIFO (FBatch, FHead, FLocalCount) of up to
  Capacity messages. Drain moves every published message of the shared ring
  into it (string references are moved, not copied) and frees the slots at
  once; the writer then escapes and writes a small chunk and drains again,
  so the producers get the room back long before the slow part is done. }
procedure TsgcTraderRecorder.TWriter.Grow;
var
  vNew: TArray<TSlot>;
  k, vFrom: Integer;
begin
  SetLength(vNew, Min(FOwner.FCapacity, Max(1024, 2 * Length(FBatch))));
  for k := 0 to FLocalCount - 1 do
  begin
    vFrom := (FHead + k) mod Length(FBatch);
    vNew[k].RecvMs := FBatch[vFrom].RecvMs;
    vNew[k].GapBefore := FBatch[vFrom].GapBefore;
    Pointer(vNew[k].Channel) := Pointer(FBatch[vFrom].Channel);
    Pointer(FBatch[vFrom].Channel) := nil;
    Pointer(vNew[k].Raw) := Pointer(FBatch[vFrom].Raw);
    Pointer(FBatch[vFrom].Raw) := nil;
  end;
  FBatch := vNew;
  FHead := 0;
end;

procedure TsgcTraderRecorder.TWriter.Drain;
var
  vIndex, vTo: Integer;
begin
  while FLocalCount < FOwner.FCapacity do
  begin
    vIndex := FOwner.TakeSlot;
    if vIndex < 0 then
      Break;
    if FLocalCount = Length(FBatch) then
      Grow;
    vTo := (FHead + FLocalCount) mod Length(FBatch);
    FBatch[vTo].RecvMs := FOwner.FSlots[vIndex].RecvMs;
    FBatch[vTo].GapBefore := FOwner.FSlots[vIndex].GapBefore;
    Pointer(FBatch[vTo].Channel) := Pointer(FOwner.FSlots[vIndex].Channel);
    Pointer(FOwner.FSlots[vIndex].Channel) := nil;
    Pointer(FBatch[vTo].Raw) := Pointer(FOwner.FSlots[vIndex].Raw);
    Pointer(FOwner.FSlots[vIndex].Raw) := nil;
    FOwner.ReleaseSlot(vIndex);
    Inc(FLocalCount);
  end;
end;

procedure TsgcTraderRecorder.TWriter.WriteChunk;
var
  k: Integer;
begin
  for k := 1 to Min(FLocalCount, 256) do
  begin
    if FBatch[FHead].GapBefore > 0 then
      WriteGap(FBatch[FHead].GapBefore);
    WriteSlot(FBatch[FHead]);
    FBatch[FHead].Channel := '';
    FBatch[FHead].Raw := '';
    FHead := (FHead + 1) mod Length(FBatch);
    Dec(FLocalCount);
  end;
end;

procedure TsgcTraderRecorder.TWriter.Execute;
var
  vGap: Int64;
begin
  NameThreadForDebugging('sgcTraderRecorder');
  try
    while True do
    begin
      Drain;
      if FLocalCount > 0 then
      begin
        WriteChunk;
        Continue;
      end;
      // the ring is empty
      FlushOut;
      // Close sets FStopping after its last Add, so read it before the
      // final emptiness check
      if FOwner.FStopping then
      begin
        if FOwner.TakeSlot < 0 then
          Break;
        Continue;
      end;
      // announce the wait, then check again so no wake up is lost
      TInterlocked.Exchange(FOwner.FWaiting, 1);
      if (FOwner.TakeSlot < 0) and not FOwner.FStopping then
        FOwner.FWake.WaitFor(100);
      TInterlocked.Exchange(FOwner.FWaiting, 0);
    end;
    vGap := TInterlocked.Exchange(FOwner.FPendingGap, 0);
    if vGap > 0 then
      WriteGap(vGap);
    FlushOut;
  except
    on E: Exception do
    begin
      FError := E.Message;
      if FError = '' then
        FError := E.ClassName;
    end;
  end;
  FreeAndNil(FStream);
end;

procedure TsgcTraderRecorder.TWriter.FlushOut;
begin
  if FOutLen > 0 then
  begin
    FStream.WriteBuffer(FOut[0], FOutLen);
    FOutLen := 0;
  end;
end;

procedure TsgcTraderRecorder.TWriter.OutAddAscii(const aText: string);
var
  I: Integer;
begin
  if FOutLen + Length(aText) > Length(FOut) then
    FlushOut;
  for I := 1 to Length(aText) do
    FOut[FOutLen + I - 1] := Byte(aText[I]);
  Inc(FOutLen, Length(aText));
  Inc(FFileBytes, Length(aText));
end;

procedure TsgcTraderRecorder.TWriter.LineEnsure(aCount: Integer);
begin
  if FLineLen + aCount > Length(FLine) then
    SetLength(FLine, Max(FLineLen + aCount, 2 * Length(FLine)));
end;

procedure TsgcTraderRecorder.TWriter.LineAddAscii(const aText: string);
var
  I: Integer;
begin
  LineEnsure(Length(aText));
  for I := 1 to Length(aText) do
    FLine[FLineLen + I - 1] := Byte(aText[I]);
  Inc(FLineLen, Length(aText));
end;

procedure TsgcTraderRecorder.TWriter.LineAddInt(aValue: Int64);
var
  vDigits: array [0 .. 19] of Byte;
  vN: Integer;
  vU: UInt64;
  vC: Cardinal;
begin
  LineEnsure(21);
  if aValue < 0 then
  begin
    FLine[FLineLen] := Ord('-');
    Inc(FLineLen);
    vU := UInt64(-(aValue + 1)) + 1;
  end
  else
    vU := UInt64(aValue);
  vN := 0;
  while vU > High(Cardinal) do
  begin
    vDigits[vN] := Byte(vU mod 10) + 48;
    vU := vU div 10;
    Inc(vN);
  end;
  vC := Cardinal(vU);
  repeat
    vDigits[vN] := Byte(vC mod 10) + 48;
    vC := vC div 10;
    Inc(vN);
  until vC = 0;
  while vN > 0 do
  begin
    Dec(vN);
    FLine[FLineLen] := vDigits[vN];
    Inc(FLineLen);
  end;
end;

procedure TsgcTraderRecorder.TWriter.LineAddJsonString(const aText: string);
var
  vLen, I: Integer;
  vSrc: PChar;
  vP: PByte;
  c, c2: Cardinal;
begin
  vLen := Length(aText);
  // worst case: 6 bytes (\uXXXX) per UTF-16 unit plus the quotes
  LineEnsure(vLen * 6 + 2);
  vP := @FLine[FLineLen];
  vP^ := Ord('"');
  Inc(vP);
  vSrc := PChar(aText);
  I := 0;
  while I < vLen do
  begin
    c := Ord(vSrc[I]);
    if c < $80 then
    begin
      if c >= $20 then
      begin
        if (c = Ord('"')) or (c = Ord('\')) then
        begin
          vP[0] := Ord('\');
          vP[1] := Byte(c);
          Inc(vP, 2);
        end
        else
        begin
          vP^ := Byte(c);
          Inc(vP);
        end;
      end
      else if c = 10 then
      begin
        vP[0] := Ord('\');
        vP[1] := Ord('n');
        Inc(vP, 2);
      end
      else if c = 13 then
      begin
        vP[0] := Ord('\');
        vP[1] := Ord('r');
        Inc(vP, 2);
      end
      else if c = 9 then
      begin
        vP[0] := Ord('\');
        vP[1] := Ord('t');
        Inc(vP, 2);
      end
      else
      begin
        vP[0] := Ord('\');
        vP[1] := Ord('u');
        vP[2] := Ord('0');
        vP[3] := Ord('0');
        vP[4] := cHexDigits[c shr 4];
        vP[5] := cHexDigits[c and $F];
        Inc(vP, 6);
      end;
    end
    else if c < $800 then
    begin
      vP[0] := Byte($C0 or (c shr 6));
      vP[1] := Byte($80 or (c and $3F));
      Inc(vP, 2);
    end
    else if (c >= $D800) and (c <= $DFFF) then
    begin
      if (c <= $DBFF) and (I + 1 < vLen) then
        c2 := Ord(vSrc[I + 1])
      else
        c2 := 0;
      if (c2 >= $DC00) and (c2 <= $DFFF) then
      begin
        c := $10000 + ((c - $D800) shl 10) + (c2 - $DC00);
        vP[0] := Byte($F0 or (c shr 18));
        vP[1] := Byte($80 or ((c shr 12) and $3F));
        vP[2] := Byte($80 or ((c shr 6) and $3F));
        vP[3] := Byte($80 or (c and $3F));
        Inc(vP, 4);
        Inc(I);
      end
      else
      begin
        // unpaired surrogate: not representable in UTF-8, keep it exact
        vP[0] := Ord('\');
        vP[1] := Ord('u');
        vP[2] := cHexDigits[(c shr 12) and $F];
        vP[3] := cHexDigits[(c shr 8) and $F];
        vP[4] := cHexDigits[(c shr 4) and $F];
        vP[5] := cHexDigits[c and $F];
        Inc(vP, 6);
      end;
    end
    else
    begin
      vP[0] := Byte($E0 or (c shr 12));
      vP[1] := Byte($80 or ((c shr 6) and $3F));
      vP[2] := Byte($80 or (c and $3F));
      Inc(vP, 3);
    end;
    Inc(I);
  end;
  vP^ := Ord('"');
  Inc(vP);
  FLineLen := vP - PByte(@FLine[0]);
end;

procedure TsgcTraderRecorder.TWriter.LineAppend;
begin
  if (FMaxBytes > 0) and (FFileRecords > 0) and
    (FFileBytes + FLineLen > FMaxBytes) then
    Rotate;
  if FOutLen + FLineLen > Length(FOut) then
  begin
    FlushOut;
    if FLineLen > Length(FOut) then
    begin
      FStream.WriteBuffer(FLine[0], FLineLen);
      Inc(FFileBytes, FLineLen);
      Exit;
    end;
  end;
  Move(FLine[0], FOut[FOutLen], FLineLen);
  Inc(FOutLen, FLineLen);
  Inc(FFileBytes, FLineLen);
end;

procedure TsgcTraderRecorder.TWriter.Rotate;
begin
  FlushOut;
  FreeAndNil(FStream);
  Inc(FPart);
  FStream := TFileStream.Create(sgcReplayPartName(FFileName, FPart),
    fmCreate or fmShareDenyWrite);
  FFileBytes := 0;
  FFileRecords := 0;
  WriteHeader;
end;

procedure TsgcTraderRecorder.TWriter.WriteHeader;
begin
  OutAddAscii('{"sgcTraderReplay":1,"start":' + IntToStr(FOwner.FTimeSource())
    + '}'#10);
end;

procedure TsgcTraderRecorder.TWriter.WriteGap(aCount: Int64);
begin
  FLineLen := 0;
  LineAddAscii('{"sgcTraderReplay":1,"dropped":');
  LineAddInt(aCount);
  LineAddAscii('}'#10);
  LineAppend;
end;

procedure TsgcTraderRecorder.TWriter.WriteSlot(const aSlot: TSlot);
begin
  FLineLen := 0;
  LineAddAscii('{"t":');
  LineAddInt(aSlot.RecvMs);
  LineAddAscii(',"c":');
  LineAddJsonString(aSlot.Channel);
  LineAddAscii(',"m":');
  LineAddJsonString(aSlot.Raw);
  LineAddAscii('}'#10);
  LineAppend;
  Inc(FFileRecords);
end;

{ TsgcTraderRecorder }

constructor TsgcTraderRecorder.Create(aCapacity: Integer;
  const aTimeSource: TFunc<Int64>);
var
  I: Integer;
begin
  inherited Create;
  if aCapacity < 1 then
    raise EsgcTraderReplay.Create('aCapacity must be at least 1');
  FCapacity := aCapacity;
  if Assigned(aTimeSource) then
    FTimeSource := aTimeSource
  else
    FTimeSource := sgcReplayUtcNowMs;
  // bounded ring (Vyukov): slot i is free for the producer at position i
  SetLength(FSlots, FCapacity);
  for I := 0 to FCapacity - 1 do
    FSlots[I].Seq := I;
  FWake := TEvent.Create(nil, False, False, '');
end;

destructor TsgcTraderRecorder.Destroy;
begin
  if FWake <> nil then
    DoClose;
  FWake.Free;
  inherited;
end;

function TsgcTraderRecorder.TakeSlot: Integer;
var
  vIndex: Integer;
begin
  vIndex := FDequeuePos mod FCapacity;
  if sgcReplayAtomicRead(FSlots[vIndex].Seq) = FDequeuePos + 1 then
    Result := vIndex
  else
    Result := -1;
end;

procedure TsgcTraderRecorder.ReleaseSlot(aIndex: Integer);
begin
  FSlots[aIndex].Channel := '';
  FSlots[aIndex].Raw := '';
  TInterlocked.Exchange(FSlots[aIndex].Seq, FDequeuePos + FCapacity);
  Inc(FDequeuePos);
end;

procedure TsgcTraderRecorder.Open(const aFileName: string; aMaxBytes: Int64);
var
  vPart, vIndex: Integer;
  vName: string;
  vStream: TFileStream;
begin
  if FWriter <> nil then
    raise EsgcTraderReplay.Create('The recorder is already open');
  if aMaxBytes < 0 then
    raise EsgcTraderReplay.Create('aMaxBytes must be 0 or positive');
  vPart := 1;
  vName := sgcReplayPartName(aFileName, vPart);
  while FileExists(vName) do
  begin
    if not System.SysUtils.DeleteFile(vName) then
      raise EsgcTraderReplay.CreateFmt('Cannot delete %s', [vName]);
    Inc(vPart);
    vName := sgcReplayPartName(aFileName, vPart);
  end;
  vStream := TFileStream.Create(aFileName, fmCreate or fmShareDenyWrite);
  // discard messages that raced with the previous Close
  vIndex := TakeSlot;
  while vIndex >= 0 do
  begin
    ReleaseSlot(vIndex);
    vIndex := TakeSlot;
  end;
  TInterlocked.Exchange(FDropped, 0);
  TInterlocked.Exchange(FPendingGap, 0);
  FTruncated := False;
  FStopping := False;
  FWaiting := 0;
  FActive := True;
  try
    FWriter := TWriter.Create(Self, vStream, aFileName, aMaxBytes);
  except
    FActive := False;
    raise;
  end;
end;

function TsgcTraderRecorder.DoClose: string;
begin
  Result := '';
  if FWriter = nil then
    Exit;
  FActive := False;
  FStopping := True;
  FWake.SetEvent;
  FWriter.WaitFor;
  Result := FWriter.FError;
  FreeAndNil(FWriter);
end;

procedure TsgcTraderRecorder.Close;
var
  vError: string;
begin
  vError := DoClose;
  if vError <> '' then
    raise EsgcTraderReplay.Create('Recording failed: ' + vError);
end;

procedure TsgcTraderRecorder.Add(const aChannel: string; aRecvMs: Int64;
  const aRaw: string);
var
  vPos, vOld, vGap: Int64;
  vIndex: Integer;
begin
  if not FActive then
    Exit;
  vPos := sgcReplayAtomicRead(FEnqueuePos);
  while True do
  begin
    vIndex := vPos mod FCapacity;
    vOld := sgcReplayAtomicRead(FSlots[vIndex].Seq) - vPos;
    if vOld = 0 then
    begin
      vOld := TInterlocked.CompareExchange(FEnqueuePos, vPos + 1, vPos);
      if vOld = vPos then
        Break;
      vPos := vOld;
    end
    else if vOld < 0 then
    begin
      // the ring is full: drop and remember the gap
      TInterlocked.Increment(FDropped);
      TInterlocked.Increment(FPendingGap);
      FTruncated := True;
      Exit;
    end
    else
      vPos := sgcReplayAtomicRead(FEnqueuePos);
  end;
  vGap := 0;
  if sgcReplayAtomicRead(FPendingGap) <> 0 then
    vGap := TInterlocked.Exchange(FPendingGap, 0);
  FSlots[vIndex].RecvMs := aRecvMs;
  FSlots[vIndex].GapBefore := vGap;
  FSlots[vIndex].Channel := aChannel;
  FSlots[vIndex].Raw := aRaw;
  // publishes the slot (full barrier), then wakes a waiting writer
  TInterlocked.Exchange(FSlots[vIndex].Seq, vPos + 1);
  if (FWaiting <> 0) and (TInterlocked.CompareExchange(FWaiting, 0, 1) = 1) then
    FWake.SetEvent;
end;

function TsgcTraderRecorder.GetDroppedCount: Int64;
begin
  Result := sgcReplayAtomicRead(FDropped);
end;

function TsgcTraderRecorder.GetTruncated: Boolean;
begin
  Result := FTruncated;
end;

{ TsgcTraderPlayer.TReader }

constructor TsgcTraderPlayer.TReader.Create(const aFileName: string);
begin
  inherited Create;
  FFileName := aFileName;
  SetLength(FBuf, cReadSize);
  OpenPart(aFileName, True);
end;

destructor TsgcTraderPlayer.TReader.Destroy;
begin
  FreeAndNil(FStream);
  inherited;
end;

function TsgcTraderPlayer.TReader.OpenPart(const aFileName: string;
  aFirst: Boolean): Boolean;
var
  vData: PByte;
  vLen: Integer;
  vKind: TsgcReplayLineKind;
  vRecord: TsgcTraderReplayRecord;
  vVersion, vValue: Int64;
begin
  Result := False;
  if not aFirst and not FileExists(aFileName) then
    Exit;
  FStream := TFileStream.Create(aFileName, fmOpenRead or fmShareDenyNone);
  FBufPos := 0;
  FBufLen := 0;
  vVersion := 0;
  if ReadLine(vData, vLen) then
    vKind := sgcReplayParseLine(vData, vLen, vRecord, vVersion, vValue)
  else
    vKind := rlkMalformed;
  if (vKind = rlkHeader) and (vVersion = 1) then
    Exit(True);
  FreeAndNil(FStream);
  if aFirst then
  begin
    if vKind = rlkHeader then
      raise EsgcTraderReplay.CreateFmt('Unsupported replay version %d in %s',
        [vVersion, aFileName]);
    raise EsgcTraderReplay.CreateFmt('%s is not a sgcTrader replay file',
      [aFileName]);
  end;
end;

function TsgcTraderPlayer.TReader.ReadLine(out aData: PByte;
  out aLen: Integer): Boolean;
var
  vStart, k, vLineLen, vCount: Integer;
  vSpan: Boolean;
begin
  aData := nil;
  aLen := 0;
  vSpan := False;
  vLineLen := 0;
  while True do
  begin
    if FBufPos >= FBufLen then
    begin
      FBufPos := 0;
      FBufLen := FStream.Read(FBuf[0], Length(FBuf));
      if FBufLen <= 0 then
      begin
        FBufLen := 0;
        // the last line has no line feed
        if not vSpan then
          Exit(False);
        aData := @FLine[0];
        aLen := vLineLen;
        Break;
      end;
    end;
    vStart := FBufPos;
    k := vStart;
    while (k < FBufLen) and (FBuf[k] <> 10) do
      Inc(k);
    if (k = FBufLen) or vSpan then
    begin
      // the line continues in the next block, or ends a spanning line
      vCount := k - vStart;
      if vCount > 0 then
      begin
        if vLineLen + vCount > Length(FLine) then
          SetLength(FLine, Max(vLineLen + vCount, 2 * Length(FLine)));
        Move(FBuf[vStart], FLine[vLineLen], vCount);
        Inc(vLineLen, vCount);
      end;
      vSpan := True;
      if k = FBufLen then
      begin
        FBufPos := FBufLen;
        Continue;
      end;
      FBufPos := k + 1;
      if vLineLen > 0 then
        aData := @FLine[0];
      aLen := vLineLen;
      Break;
    end;
    FBufPos := k + 1;
    aData := @FBuf[vStart];
    aLen := k - vStart;
    Break;
  end;
  if (aLen > 0) and (aData[aLen - 1] = 13) then
    Dec(aLen);
  Result := True;
end;

function TsgcTraderPlayer.TReader.Next(out aRecord
  : TsgcTraderReplayRecord): Boolean;
var
  vData: PByte;
  vLen: Integer;
  vVersion, vValue: Int64;
begin
  Result := False;
  while FStream <> nil do
  begin
    if not ReadLine(vData, vLen) then
    begin
      FreeAndNil(FStream);
      Inc(FPart);
      OpenPart(sgcReplayPartName(FFileName, FPart), False);
      Continue;
    end;
    case sgcReplayParseLine(vData, vLen, aRecord, vVersion, vValue) of
      rlkRecord:
        Exit(True);
      rlkGap:
        if vVersion = 1 then
        begin
          Inc(FDropped, vValue);
          FTruncated := True;
        end
        else
          Inc(FMalformed);
    else
      // malformed, or a header that is not the first line of a file
      Inc(FMalformed);
    end;
  end;
  aRecord := Default (TsgcTraderReplayRecord);
end;

{ TsgcTraderPlayer.TPlayThread }

constructor TsgcTraderPlayer.TPlayThread.Create(aOwner: TsgcTraderPlayer);
begin
  inherited Create(True);
  FOwner := aOwner;
  FreeOnTerminate := False;
end;

procedure TsgcTraderPlayer.TPlayThread.Execute;
begin
  NameThreadForDebugging('sgcTraderPlayer');
  FOwner.PlayLoop;
end;

{ TsgcTraderPlayer }

constructor TsgcTraderPlayer.Create;
begin
  inherited Create;
  FLock := TCriticalSection.Create;
  FCountLock := TCriticalSection.Create;
  FWake := TEvent.Create(nil, False, False, '');
end;

destructor TsgcTraderPlayer.Destroy;
begin
  if FLock <> nil then
    Close;
  FWake.Free;
  FCountLock.Free;
  FLock.Free;
  inherited;
end;

function TsgcTraderPlayer.IsPlayThread: Boolean;
begin
  Result := (FPlayThreadId <> 0) and (TThread.Current.ThreadID = FPlayThreadId);
end;

procedure TsgcTraderPlayer.JoinFinished;
begin
  if FThread = nil then
    Exit;
  if IsPlayThread then
    raise EsgcTraderReplay.Create('Not allowed on the playback thread');
  if GetPlaying then
    raise EsgcTraderReplay.Create('Playback is running');
  FThread.WaitFor;
  FreeAndNil(FThread);
  FPlayThreadId := 0;
end;

procedure TsgcTraderPlayer.Open(const aFileName: string);
var
  vReader: TReader;
begin
  Close;
  vReader := TReader.Create(aFileName);
  FReader := vReader;
  FFileName := aFileName;
  FLock.Enter;
  try
    FPosition := 0;
    FMalformed := 0;
    FDropped := 0;
    FTruncated := False;
  finally
    FLock.Leave;
  end;
  FCountLock.Enter;
  try
    FCount := 0;
    FCountKnown := False;
  finally
    FCountLock.Leave;
  end;
end;

procedure TsgcTraderPlayer.Close;
begin
  if IsPlayThread then
    raise EsgcTraderReplay.Create('Not allowed on the playback thread');
  Stop;
  FreeAndNil(FReader);
  FHasPending := False;
  FPending := Default (TsgcTraderReplayRecord);
  FCountLock.Enter;
  try
    FFileName := '';
    FCount := 0;
    FCountKnown := False;
  finally
    FCountLock.Leave;
  end;
end;

function TsgcTraderPlayer.Fetch(out aRecord: TsgcTraderReplayRecord): Boolean;
begin
  if FHasPending then
  begin
    aRecord := FPending;
    FPending := Default (TsgcTraderReplayRecord);
    FHasPending := False;
    Exit(True);
  end;
  Result := FReader.Next(aRecord);
  FLock.Enter;
  try
    FMalformed := FReader.FMalformed;
    FDropped := FReader.FDropped;
    FTruncated := FReader.FTruncated;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderPlayer.Next(out aRecord: TsgcTraderReplayRecord): Boolean;
begin
  JoinFinished;
  if FReader = nil then
  begin
    aRecord := Default (TsgcTraderReplayRecord);
    Exit(False);
  end;
  Result := Fetch(aRecord);
  if Result then
  begin
    FLock.Enter;
    try
      Inc(FPosition);
    finally
      FLock.Leave;
    end;
  end;
end;

procedure TsgcTraderPlayer.Play(aSpeed: Double;
  const aOnRecord: TProc<TsgcTraderReplayRecord>);
begin
  if IsNan(aSpeed) or (aSpeed < 0) then
    raise EsgcTraderReplay.Create('aSpeed must be 0 or positive');
  if not Assigned(aOnRecord) then
    raise EsgcTraderReplay.Create('aOnRecord is required');
  if FReader = nil then
    raise EsgcTraderReplay.Create('No replay file is open');
  JoinFinished;
  FSpeed := aSpeed;
  FOnRecord := aOnRecord;
  FPlayFinished := FOnFinished;
  FLock.Enter;
  try
    FStopRequested := False;
    FPaused := False;
    FPlaying := True;
  finally
    FLock.Leave;
  end;
  FWake.ResetEvent;
  try
    FThread := TPlayThread.Create(Self);
  except
    FLock.Enter;
    try
      FPlaying := False;
    finally
      FLock.Leave;
    end;
    raise;
  end;
  FPlayThreadId := FThread.ThreadID;
  FThread.Start;
end;

procedure TsgcTraderPlayer.Pause;
begin
  FLock.Enter;
  try
    if FPlaying then
      FPaused := True;
  finally
    FLock.Leave;
  end;
  FWake.SetEvent;
end;

procedure TsgcTraderPlayer.Resume;
begin
  FLock.Enter;
  try
    FPaused := False;
  finally
    FLock.Leave;
  end;
  FWake.SetEvent;
end;

procedure TsgcTraderPlayer.Stop;
begin
  if FThread = nil then
    Exit;
  FLock.Enter;
  try
    FStopRequested := True;
  finally
    FLock.Leave;
  end;
  FWake.SetEvent;
  // called from aOnRecord: the thread ends when the callback returns
  if IsPlayThread then
    Exit;
  FThread.WaitFor;
  FreeAndNil(FThread);
  FPlayThreadId := 0;
end;

function TsgcTraderPlayer.WaitWhilePaused(var aBaseMs: Double): Boolean;
var
  vPaused: Boolean;
  vStart: Double;
begin
  FLock.Enter;
  try
    if FStopRequested then
      Exit(False);
    vPaused := FPaused;
  finally
    FLock.Leave;
  end;
  Result := True;
  if not vPaused then
    Exit;
  vStart := sgcReplayTickMs;
  while True do
  begin
    FWake.WaitFor(1000);
    FLock.Enter;
    try
      if FStopRequested then
        Exit(False);
      vPaused := FPaused;
    finally
      FLock.Leave;
    end;
    if not vPaused then
      Break;
  end;
  // the pause does not count as recorded time
  aBaseMs := aBaseMs + (sgcReplayTickMs - vStart);
end;

procedure TsgcTraderPlayer.PlayLoop;
var
  vRecord: TsgcTraderReplayRecord;
  vFinished, vHaveBase: Boolean;
  vFirstMs: Int64;
  vBaseMs, vRemain: Double;
begin
  vFinished := False;
  vHaveBase := False;
  vFirstMs := 0;
  vBaseMs := 0;
  try
    while WaitWhilePaused(vBaseMs) do
    begin
      if not Fetch(vRecord) then
      begin
        vFinished := True;
        Break;
      end;
      if FSpeed > 0 then
      begin
        if not vHaveBase then
        begin
          vHaveBase := True;
          vFirstMs := vRecord.RecvMs;
          vBaseMs := sgcReplayTickMs;
        end;
        // the target is absolute, so a late wake up is caught up at once
        while True do
        begin
          vRemain := vBaseMs + (vRecord.RecvMs - vFirstMs) / FSpeed -
            sgcReplayTickMs;
          if vRemain <= 0 then
            Break;
          if vRemain > 1000 then
            vRemain := 1000;
          FWake.WaitFor(Cardinal(Ceil(vRemain)));
          if not WaitWhilePaused(vBaseMs) then
          begin
            FPending := vRecord;
            FHasPending := True;
            Exit;
          end;
        end;
      end;
      FLock.Enter;
      try
        Inc(FPosition);
      finally
        FLock.Leave;
      end;
      FOnRecord(vRecord);
    end;
  finally
    FLock.Enter;
    try
      FPlaying := False;
      FPaused := False;
    finally
      FLock.Leave;
    end;
  end;
  if vFinished and Assigned(FPlayFinished) then
    FPlayFinished();
end;

function TsgcTraderPlayer.GetCount: Int64;
var
  vReader: TReader;
  vRecord: TsgcTraderReplayRecord;
  vCount: Int64;
begin
  FCountLock.Enter;
  try
    if not FCountKnown and (FFileName <> '') then
    begin
      vCount := 0;
      vReader := TReader.Create(FFileName);
      try
        while vReader.Next(vRecord) do
          Inc(vCount);
      finally
        vReader.Free;
      end;
      FCount := vCount;
      FCountKnown := True;
    end;
    Result := FCount;
  finally
    FCountLock.Leave;
  end;
end;

function TsgcTraderPlayer.GetDroppedCount: Int64;
begin
  FLock.Enter;
  try
    Result := FDropped;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderPlayer.GetMalformedCount: Int64;
begin
  FLock.Enter;
  try
    Result := FMalformed;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderPlayer.GetPaused: Boolean;
begin
  FLock.Enter;
  try
    Result := FPaused and FPlaying;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderPlayer.GetPlaying: Boolean;
begin
  FLock.Enter;
  try
    Result := FPlaying;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderPlayer.GetPosition: Int64;
begin
  FLock.Enter;
  try
    Result := FPosition;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderPlayer.GetTruncated: Boolean;
begin
  FLock.Enter;
  try
    Result := FTruncated;
  finally
    FLock.Leave;
  end;
end;

end.
