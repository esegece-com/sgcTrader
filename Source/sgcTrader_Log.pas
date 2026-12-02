{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Log;

{$I sgcVer.inc}

interface

uses
  System.SysUtils, System.Classes, System.SyncObjs,
  System.Generics.Collections,
  // sgc
  sgcTrader_Clock;

type
  TsgcTraderLogLevel = (tllDebug, tllInfo, tllWarn, tllError);

  { Asynchronous application log.

    Producers (any thread, socket threads included) only append an entry to
    an in-memory queue under a short lock; they never touch the disk. One
    writer thread drains the queue: it wakes every FlushIntervalMs, or at
    once after an Error line or a Flush/Stop request, and writes the whole
    batch with as few WriteFile calls as possible.

    The queue holds at most MaxQueue pending entries for Debug and Info: when
    it is full those lines are dropped and counted in DroppedCount. Warn and
    Error lines are always queued, even above MaxQueue.

    File: <Folder>\sgcTrader.log, UTF-8 without BOM, CRLF line ends. When the
    next line would make it larger than MaxFileSize, it is renamed to
    sgcTrader.1.log (sgcTrader.1.log to sgcTrader.2.log and so on, keeping
    KeepFiles old files) and a new sgcTrader.log is started.

    Line: <ISO 8601 UTC ms> <LEVEL> [<category>] [<thread id>] <message>
    for example 2026-11-25T10:15:30.123Z INFO  [Bus] [4321] started
    LEVEL is DEBUG, INFO, WARN or ERROR padded to 5 characters. CR and LF in
    the category or the message are written as \r and \n, so every entry is
    one line.

    The first instance created becomes the global log returned by
    sgcTraderLog until it is destroyed. The application creates it before it
    starts other threads and destroys it after they have stopped.

    Thread safety: Log, Debug, Info, Warn, Error, IsEnabled, MinLevel,
    DroppedCount and Flush may be called from any thread. Stop and Destroy
    are called by the owner thread, once the producers are done. }
  TsgcTraderLog = class
  private type
    TEntry = record
      Time: Int64;
      Level: TsgcTraderLogLevel;
      ThreadId: Cardinal;
      Category: string;
      Text: string;
    end;
  private
    FNull: Boolean;
    FFolder: string;
    FFileName: string;
    FTimeSource: TsgcTraderTimeSource;
    FMaxQueue: Integer;
    FMaxFileSize: Int64;
    FKeepFiles: Integer;
    FFlushIntervalMs: Cardinal;
    FMinLevel: Integer;
    // producer / writer shared state, guarded by FLock
    FLock: TCriticalSection;
    FWritten: TConditionVariableCS;
    FWake: TEvent;
    FQueue: TList<TEntry>;
    FDropped: Int64;
    FQueuedSeq: Int64;
    FWrittenSeq: Int64;
    FStopped: Boolean;
    FWriter: TThread;
    // writer thread only
    FFile: TFileStream;
    FFileSize: Int64;
    FBuf: TBytes;
    FBufLen: Integer;
    constructor CreateNull;
    procedure WriterLoop;
    procedure WriteBatch(aBatch: TList<TEntry>);
    procedure AppendLine(const aLine: string);
    procedure WriteBuffer;
    procedure OpenFile;
    procedure CloseFile;
    procedure Rotate;
    function RotatedName(aIndex: Integer): string;
    function GetMinLevel: TsgcTraderLogLevel;
    procedure SetMinLevel(const aValue: TsgcTraderLogLevel);
    function GetDroppedCount: Int64;
  public
    { aFolder is created when missing. aTimeSource gives the entry time
      (Int64 ms UTC epoch), sgcTraderUtcNowMs when nil. }
    constructor Create(const aFolder: string;
      const aTimeSource: TsgcTraderTimeSource = nil; aMaxQueue: Integer = 20000;
      aMaxFileSize: Int64 = 10485760; aKeepFiles: Integer = 5;
      aFlushIntervalMs: Cardinal = 200);
    destructor Destroy; override;
    { True when a line of aLevel would be queued (aLevel >= MinLevel) }
    function IsEnabled(aLevel: TsgcTraderLogLevel): Boolean;
    procedure Log(aLevel: TsgcTraderLogLevel;
      const aCategory, aMessage: string); overload;
    procedure Log(aLevel: TsgcTraderLogLevel; const aCategory, aFormat: string;
      const aArgs: array of const); overload;
    procedure Debug(const aCategory, aMessage: string); overload;
    procedure Debug(const aCategory, aFormat: string;
      const aArgs: array of const); overload;
    procedure Info(const aCategory, aMessage: string); overload;
    procedure Info(const aCategory, aFormat: string;
      const aArgs: array of const); overload;
    procedure Warn(const aCategory, aMessage: string); overload;
    procedure Warn(const aCategory, aFormat: string;
      const aArgs: array of const); overload;
    procedure Error(const aCategory, aMessage: string); overload;
    procedure Error(const aCategory, aFormat: string;
      const aArgs: array of const); overload;
    { Waits until every line queued before the call is written to the file.
      Returns False when aTimeoutMs ($FFFFFFFF = INFINITE) elapsed first. }
    function Flush(aTimeoutMs: Cardinal = $FFFFFFFF): Boolean;
    { Writes everything queued, stops the writer thread and closes the file.
      Later lines are ignored. Called by Destroy. }
    procedure Stop;
    property MinLevel: TsgcTraderLogLevel read GetMinLevel write SetMinLevel;
    { Debug and Info lines not queued because the queue was full }
    property DroppedCount: Int64 read GetDroppedCount;
    property Folder: string read FFolder;
    property FileName: string read FFileName;
    property MaxQueue: Integer read FMaxQueue;
    property MaxFileSize: Int64 read FMaxFileSize;
    property KeepFiles: Integer read FKeepFiles;
    property FlushIntervalMs: Cardinal read FFlushIntervalMs;
  end;

  { The global log: the first TsgcTraderLog created, or a no-op instance
    when there is none. Never nil. }
function sgcTraderLog: TsgcTraderLog;

{ Masks the values of sensitive fields (signature, sign, apiKey, api_key,
  apikey, secret, apiSecret, secretKey, secret_key, passphrase, password,
  listenKey, token, access_token, refresh_token, X-MBX-APIKEY, OK-ACCESS-KEY,
  OK-ACCESS-SIGN, OK-ACCESS-PASSPHRASE, X-BAPI-API-KEY, X-BAPI-SIGN,
  CB-ACCESS-KEY, Authorization) with "***". Keys are matched case
  insensitive as whole words, in JSON ("key":"v", "key":123, \"key\":\"v\"),
  query strings and forms (key=v) and header lines (key: v up to the line
  end). For Authorization the scheme is kept: "Bearer ***". Single pass,
  returns S itself when nothing is masked. Thread safe. }
function sgcTraderRedact(const S: string): string;

{ Int64 ms UTC epoch as ISO 8601 with milliseconds: 2026-11-25T10:15:30.123Z }
function sgcTraderIsoUtc(aMs: Int64): string;

implementation

uses
  Winapi.Windows;

const
  CS_LOG_FILE = 'sgcTrader';
  CS_LOG_EXT = '.log';
  CS_WRITE_CHUNK = 1048576;
  CS_FLUSH_WAIT_SLICE = 1000;
  CS_LEVEL_NAMES: array [TsgcTraderLogLevel] of string = ('DEBUG', 'INFO ',
    'WARN ', 'ERROR');

type
  TsgcTraderLogWriter = class(TThread)
  private
    FLog: TsgcTraderLog;
  protected
    procedure Execute; override;
  public
    constructor Create(aLog: TsgcTraderLog);
  end;

var
  GLog: TsgcTraderLog;
  GNullLog: TsgcTraderLog;

function sgcTraderLog: TsgcTraderLog;
begin
  Result := GLog;
  if Result = nil then
    Result := GNullLog;
end;

procedure PutDigits(aDest: PChar; aValue, aCount: Integer);
var
  i: Integer;
begin
  for i := aCount - 1 downto 0 do
  begin
    aDest[i] := Char(Ord('0') + aValue mod 10);
    aValue := aValue div 10;
  end;
end;

function sgcTraderIsoUtc(aMs: Int64): string;
var
  vDays, vMsOfDay: Int64;
  vYear, vMonth, vDay: Word;
  P: PChar;
begin
  if aMs < 0 then
    aMs := 0;
  vDays := aMs div MSecsPerDay;
  vMsOfDay := aMs mod MSecsPerDay;
  DecodeDate(UnixDateDelta + vDays, vYear, vMonth, vDay);
  SetLength(Result, 24);
  P := PChar(Result);
  PutDigits(P, vYear, 4);
  P[4] := '-';
  PutDigits(P + 5, vMonth, 2);
  P[7] := '-';
  PutDigits(P + 8, vDay, 2);
  P[10] := 'T';
  PutDigits(P + 11, vMsOfDay div 3600000, 2);
  P[13] := ':';
  PutDigits(P + 14, (vMsOfDay div 60000) mod 60, 2);
  P[16] := ':';
  PutDigits(P + 17, (vMsOfDay div 1000) mod 60, 2);
  P[19] := '.';
  PutDigits(P + 20, vMsOfDay mod 1000, 3);
  P[23] := 'Z';
end;

function EscapeLine(const S: string): string;
var
  i, j, vCount: Integer;
begin
  vCount := 0;
  for i := 1 to Length(S) do
    if (S[i] = #13) or (S[i] = #10) then
      Inc(vCount);
  if vCount = 0 then
    Exit(S);
  SetLength(Result, Length(S) + vCount);
  j := 1;
  for i := 1 to Length(S) do
  begin
    case S[i] of
      #13:
        begin
          Result[j] := '\';
          Result[j + 1] := 'r';
          Inc(j, 2);
        end;
      #10:
        begin
          Result[j] := '\';
          Result[j + 1] := 'n';
          Inc(j, 2);
        end;
    else
      begin
        Result[j] := S[i];
        Inc(j);
      end;
    end;
  end;
end;

function SafeFormat(const aFormat: string; const aArgs: array of const): string;
begin
  try
    Result := Format(aFormat, aArgs);
  except
    on E: Exception do
      Result := aFormat + ' [format error: ' + E.Message + ']';
  end;
end;

{ TsgcTraderLogWriter }

constructor TsgcTraderLogWriter.Create(aLog: TsgcTraderLog);
begin
  FLog := aLog;
  inherited Create(False);
end;

procedure TsgcTraderLogWriter.Execute;
begin
  NameThreadForDebugging('sgcTrader.Log');
  FLog.WriterLoop;
end;

{ TsgcTraderLog }

constructor TsgcTraderLog.CreateNull;
begin
  inherited Create;
  FNull := True;
  FMinLevel := Ord(tllInfo);
end;

constructor TsgcTraderLog.Create(const aFolder: string;
  const aTimeSource: TsgcTraderTimeSource; aMaxQueue: Integer;
  aMaxFileSize: Int64; aKeepFiles: Integer; aFlushIntervalMs: Cardinal);
begin
  inherited Create;
  if aFolder = '' then
    raise EArgumentException.Create('sgcTraderLog: Folder is empty');
  if aMaxQueue < 1 then
    raise EArgumentException.Create('sgcTraderLog: MaxQueue must be >= 1');
  if aMaxFileSize < 1 then
    raise EArgumentException.Create('sgcTraderLog: MaxFileSize must be >= 1');
  if aKeepFiles < 0 then
    raise EArgumentException.Create('sgcTraderLog: KeepFiles must be >= 0');
  if aFlushIntervalMs < 1 then
    raise EArgumentException.Create
      ('sgcTraderLog: FlushIntervalMs must be >= 1');
  FFolder := ExcludeTrailingPathDelimiter(aFolder);
  FFileName := FFolder + PathDelim + CS_LOG_FILE + CS_LOG_EXT;
  if Assigned(aTimeSource) then
    FTimeSource := aTimeSource
  else
    FTimeSource := function: Int64 begin Result := sgcTraderUtcNowMs;
end;
FMaxQueue := aMaxQueue;
FMaxFileSize := aMaxFileSize;
FKeepFiles := aKeepFiles;
FFlushIntervalMs := aFlushIntervalMs;
FMinLevel := Ord(tllInfo);
ForceDirectories(FFolder);
FLock := TCriticalSection.Create;
FWritten := TConditionVariableCS.Create;
FWake := TEvent.Create(nil, False, False, '');
FQueue := TList<TEntry>.Create;
FWriter := TsgcTraderLogWriter.Create(Self);
TInterlocked.CompareExchange<TsgcTraderLog>(GLog, Self, nil);
end;

destructor TsgcTraderLog.Destroy;
begin
  TInterlocked.CompareExchange<TsgcTraderLog>(GLog, nil, Self);
  Stop;
  CloseFile;
  FQueue.Free;
  FWake.Free;
  FWritten.Free;
  FLock.Free;
  inherited;
end;

function TsgcTraderLog.GetMinLevel: TsgcTraderLogLevel;
begin
  Result := TsgcTraderLogLevel(FMinLevel);
end;

procedure TsgcTraderLog.SetMinLevel(const aValue: TsgcTraderLogLevel);
begin
  FMinLevel := Ord(aValue);
end;

function TsgcTraderLog.GetDroppedCount: Int64;
begin
  if FNull then
    Exit(0);
  FLock.Enter;
  try
    Result := FDropped;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderLog.IsEnabled(aLevel: TsgcTraderLogLevel): Boolean;
begin
  Result := not FNull and (Ord(aLevel) >= FMinLevel);
end;

procedure TsgcTraderLog.Log(aLevel: TsgcTraderLogLevel;
  const aCategory, aMessage: string);
var
  vEntry: TEntry;
begin
  if not IsEnabled(aLevel) then
    Exit;
  vEntry.Time := FTimeSource();
  vEntry.Level := aLevel;
  vEntry.ThreadId := GetCurrentThreadId;
  vEntry.Category := aCategory;
  vEntry.Text := aMessage;
  FLock.Enter;
  try
    if FStopped then
      Exit;
    if (aLevel < tllWarn) and (FQueue.Count >= FMaxQueue) then
    begin
      Inc(FDropped);
      Exit;
    end;
    FQueue.Add(vEntry);
    Inc(FQueuedSeq);
  finally
    FLock.Leave;
  end;
  if aLevel = tllError then
    FWake.SetEvent;
end;

procedure TsgcTraderLog.Log(aLevel: TsgcTraderLogLevel;
  const aCategory, aFormat: string; const aArgs: array of const);
begin
  if IsEnabled(aLevel) then
    Log(aLevel, aCategory, SafeFormat(aFormat, aArgs));
end;

procedure TsgcTraderLog.Debug(const aCategory, aMessage: string);
begin
  Log(tllDebug, aCategory, aMessage);
end;

procedure TsgcTraderLog.Debug(const aCategory, aFormat: string;
  const aArgs: array of const);
begin
  Log(tllDebug, aCategory, aFormat, aArgs);
end;

procedure TsgcTraderLog.Info(const aCategory, aMessage: string);
begin
  Log(tllInfo, aCategory, aMessage);
end;

procedure TsgcTraderLog.Info(const aCategory, aFormat: string;
  const aArgs: array of const);
begin
  Log(tllInfo, aCategory, aFormat, aArgs);
end;

procedure TsgcTraderLog.Warn(const aCategory, aMessage: string);
begin
  Log(tllWarn, aCategory, aMessage);
end;

procedure TsgcTraderLog.Warn(const aCategory, aFormat: string;
  const aArgs: array of const);
begin
  Log(tllWarn, aCategory, aFormat, aArgs);
end;

procedure TsgcTraderLog.Error(const aCategory, aMessage: string);
begin
  Log(tllError, aCategory, aMessage);
end;

procedure TsgcTraderLog.Error(const aCategory, aFormat: string;
  const aArgs: array of const);
begin
  Log(tllError, aCategory, aFormat, aArgs);
end;

function TsgcTraderLog.Flush(aTimeoutMs: Cardinal): Boolean;
var
  vTarget: Int64;
  vStart, vElapsed: UInt64;
  vWait: Cardinal;
begin
  Result := True;
  if FNull then
    Exit;
  vStart := TThread.GetTickCount64;
  FLock.Enter;
  try
    vTarget := FQueuedSeq;
    while FWrittenSeq < vTarget do
    begin
      if FWriter = nil then
        Exit(False);
      FWake.SetEvent;
      vWait := CS_FLUSH_WAIT_SLICE;
      if aTimeoutMs <> INFINITE then
      begin
        vElapsed := TThread.GetTickCount64 - vStart;
        if vElapsed >= aTimeoutMs then
          Exit(False);
        if aTimeoutMs - vElapsed < vWait then
          vWait := Cardinal(aTimeoutMs - vElapsed);
      end;
      FWritten.WaitFor(FLock, vWait);
    end;
  finally
    FLock.Leave;
  end;
end;

procedure TsgcTraderLog.Stop;
var
  vWriter: TThread;
begin
  if FNull or (FLock = nil) then
    Exit;
  FLock.Enter;
  try
    FStopped := True;
    vWriter := FWriter;
    FWriter := nil;
  finally
    FLock.Leave;
  end;
  if vWriter <> nil then
  begin
    FWake.SetEvent;
    vWriter.WaitFor;
    vWriter.Free;
  end;
end;

procedure TsgcTraderLog.WriterLoop;
var
  vBatch, vSwap: TList<TEntry>;
  vLast: Int64;
  vStop: Boolean;
begin
  vBatch := TList<TEntry>.Create;
  try
    repeat
      FWake.WaitFor(FFlushIntervalMs);
      FLock.Enter;
      try
        vSwap := FQueue;
        FQueue := vBatch;
        vBatch := vSwap;
        vLast := FQueuedSeq;
        vStop := FStopped;
      finally
        FLock.Leave;
      end;
      if vBatch.Count > 0 then
      begin
        try
          WriteBatch(vBatch);
        except
          // disk error: this batch is lost, the file is reopened next time
          CloseFile;
        end;
        vBatch.Clear;
      end;
      FLock.Enter;
      try
        FWrittenSeq := vLast;
      finally
        FLock.Leave;
      end;
      FWritten.ReleaseAll;
    until vStop;
  finally
    vBatch.Free;
    CloseFile;
  end;
end;

procedure TsgcTraderLog.WriteBatch(aBatch: TList<TEntry>);
var
  i: Integer;
  vEntry: TEntry;
begin
  OpenFile;
  FBufLen := 0;
  for i := 0 to aBatch.Count - 1 do
  begin
    vEntry := aBatch.List[i];
    AppendLine(sgcTraderIsoUtc(vEntry.Time) + ' ' + CS_LEVEL_NAMES[vEntry.Level]
      + ' [' + EscapeLine(vEntry.Category) + '] [' +
      IntToStr(Int64(vEntry.ThreadId)) + '] ' + EscapeLine(vEntry.Text)
      + #13#10);
  end;
  WriteBuffer;
end;

procedure TsgcTraderLog.AppendLine(const aLine: string);
var
  vMax, vLen: Integer;
begin
  vMax := Length(aLine) * 3;
  if Length(FBuf) < FBufLen + vMax then
    SetLength(FBuf, FBufLen + vMax + 65536);
  vLen := WideCharToMultiByte(CP_UTF8, 0, PChar(aLine), Length(aLine),
    PAnsiChar(@FBuf[FBufLen]), vMax, nil, nil);
  if (FFileSize + FBufLen + vLen > FMaxFileSize) and (FFileSize + FBufLen > 0)
  then
  begin
    // the line does not fit: complete the current file and rotate
    if FBufLen > 0 then
    begin
      FFile.WriteBuffer(FBuf[0], FBufLen);
      Inc(FFileSize, FBufLen);
      Move(FBuf[FBufLen], FBuf[0], vLen);
      FBufLen := 0;
    end;
    Rotate;
  end;
  Inc(FBufLen, vLen);
  if FBufLen >= CS_WRITE_CHUNK then
    WriteBuffer;
end;

procedure TsgcTraderLog.WriteBuffer;
begin
  if FBufLen > 0 then
  begin
    FFile.WriteBuffer(FBuf[0], FBufLen);
    Inc(FFileSize, FBufLen);
    FBufLen := 0;
  end;
end;

procedure TsgcTraderLog.OpenFile;
begin
  if FFile <> nil then
    Exit;
  ForceDirectories(FFolder);
  if FileExists(FFileName) then
  begin
    FFile := TFileStream.Create(FFileName, fmOpenWrite or fmShareDenyWrite);
    FFileSize := FFile.Seek(Int64(0), soEnd);
  end
  else
  begin
    FFile := TFileStream.Create(FFileName, fmCreate or fmShareDenyWrite);
    FFileSize := 0;
  end;
end;

procedure TsgcTraderLog.CloseFile;
begin
  FreeAndNil(FFile);
end;

function TsgcTraderLog.RotatedName(aIndex: Integer): string;
begin
  Result := FFolder + PathDelim + CS_LOG_FILE + '.' + IntToStr(aIndex) +
    CS_LOG_EXT;
end;

procedure TsgcTraderLog.Rotate;
var
  i: Integer;
  vMoved: Boolean;
begin
  CloseFile;
  if FKeepFiles > 0 then
  begin
    for i := FKeepFiles - 1 downto 1 do
      if FileExists(RotatedName(i)) then
        MoveFileEx(PChar(RotatedName(i)), PChar(RotatedName(i + 1)),
          MOVEFILE_REPLACE_EXISTING);
    vMoved := MoveFileEx(PChar(FFileName), PChar(RotatedName(1)),
      MOVEFILE_REPLACE_EXISTING);
  end
  else
    vMoved := System.SysUtils.DeleteFile(FFileName);
  OpenFile;
  // the file could not be moved away (opened elsewhere without delete
  // sharing): keep appending and retry after another MaxFileSize bytes
  if not vMoved then
    FFileSize := 0;
end;

{ sgcTraderRedact }

const
  CS_REDACT_KEYS: array [0 .. 21] of string = ('signature', 'sign', 'apikey',
    'api_key', 'apisecret', 'secret', 'secretkey', 'secret_key', 'passphrase',
    'password', 'listenkey', 'token', 'access_token', 'refresh_token',
    'x-mbx-apikey', 'ok-access-key', 'ok-access-sign', 'ok-access-passphrase',
    'x-bapi-api-key', 'x-bapi-sign', 'cb-access-key', 'authorization');
  CS_REDACT_AUTH = 21;
  CS_MASK = '***';
  // keys per first letter, at most ('s' and 'a' have 5)
  CS_MAX_FIRST = 8;

var
  GIdent: array [0 .. 127] of Boolean;
  GKeyFirst: array [0 .. 127, 0 .. CS_MAX_FIRST - 1] of Integer;
  GKeyFirstCount: array [0 .. 127] of Integer;
  GKeyMinLen, GKeyMaxLen: Integer;

procedure InitRedactKeys;
var
  i, vFirst, vLen: Integer;
  c: Char;
begin
  for c := 'a' to 'z' do
    GIdent[Ord(c)] := True;
  for c := 'A' to 'Z' do
    GIdent[Ord(c)] := True;
  for c := '0' to '9' do
    GIdent[Ord(c)] := True;
  GIdent[Ord('_')] := True;
  GIdent[Ord('-')] := True;
  GKeyMinLen := MaxInt;
  GKeyMaxLen := 0;
  for i := Low(CS_REDACT_KEYS) to High(CS_REDACT_KEYS) do
  begin
    vFirst := Ord(CS_REDACT_KEYS[i][1]);
    GKeyFirst[vFirst, GKeyFirstCount[vFirst]] := i;
    Inc(GKeyFirstCount[vFirst]);
    vLen := Length(CS_REDACT_KEYS[i]);
    if vLen < GKeyMinLen then
      GKeyMinLen := vLen;
    if vLen > GKeyMaxLen then
      GKeyMaxLen := vLen;
  end;
end;

function LowerAscii(aChar: Char): Char; inline;
begin
  if (aChar >= 'A') and (aChar <= 'Z') then
    Result := Char(Ord(aChar) + 32)
  else
    Result := aChar;
end;

{ letters, digits, "_" and "-": a key is a whole run of these }
function IsIdent(aChar: Char): Boolean; inline;
begin
  Result := (Ord(aChar) < 128) and GIdent[Ord(aChar)];
end;

{ index of the key equal (case insensitive) to the word
  P[aPos .. aPos + aWordLen - 1], -1 when none }
function MatchKey(P: PChar; aPos, aWordLen: Integer): Integer;
var
  vFirst, n, k: Integer;
  vKey: PChar;
begin
  vFirst := Ord(LowerAscii(P[aPos]));
  for n := 0 to GKeyFirstCount[vFirst] - 1 do
  begin
    Result := GKeyFirst[vFirst, n];
    if Length(CS_REDACT_KEYS[Result]) = aWordLen then
    begin
      vKey := PChar(CS_REDACT_KEYS[Result]);
      k := 1;
      while (k < aWordLen) and (LowerAscii(P[aPos + k]) = vKey[k]) do
        Inc(k);
      if k = aWordLen then
        Exit;
    end;
  end;
  Result := -1;
end;

{ finds the value that belongs to the key in P[aPos .. aPos + aKeyLen - 1].
  aStart .. aEnd - 1 is the text to mask, aWrap the quote to put around the
  mask (a JSON scalar becomes a string), aNext where the scan continues. }
function FindValue(P: PChar; aLen, aPos, aKeyLen: Integer; aAuth: Boolean;
  out aStart, aEnd, aNext: Integer; out aWrap: string): Boolean;
var
  j, k, vCloseLen: Integer;
  vOpenQuoted, vColon: Boolean;
  vQuote: Char;
begin
  Result := False;
  aWrap := '';
  j := aPos + aKeyLen;
  // closing quote of a quoted key: " or ' or \" (JSON inside a string)
  vCloseLen := 0;
  if (P[j] = '"') or (P[j] = '''') then
    vCloseLen := 1
  else if (P[j] = '\') and (P[j + 1] = '"') then
    vCloseLen := 2;
  vOpenQuoted := (aPos > 0) and ((P[aPos - 1] = '"') or (P[aPos - 1] = ''''));
  if vOpenQuoted <> (vCloseLen > 0) then
    Exit;
  if vCloseLen > 0 then
    SetString(aWrap, P + j, vCloseLen);
  Inc(j, vCloseLen);
  while (P[j] = ' ') or (P[j] = #9) do
    Inc(j);
  if P[j] = ':' then
    vColon := True
  else if P[j] = '=' then
    vColon := False
  else
    Exit;
  Inc(j);
  while (P[j] = ' ') or (P[j] = #9) do
    Inc(j);
  if (P[j] = '\') and (P[j + 1] = '"') then
  begin
    // \"value\"
    aWrap := '';
    aStart := j + 2;
    k := aStart;
    while (k < aLen) and not((P[k] = '\') and (P[k + 1] = '"')) and
      (P[k] <> #13) and (P[k] <> #10) do
      Inc(k);
    aEnd := k;
  end
  else if (P[j] = '"') or (P[j] = '''') then
  begin
    // "value" or 'value'
    aWrap := '';
    vQuote := P[j];
    aStart := j + 1;
    k := aStart;
    while (k < aLen) and (P[k] <> vQuote) and (P[k] <> #13) and (P[k] <> #10) do
    begin
      if (vQuote = '"') and (P[k] = '\') and (k + 1 < aLen) then
        Inc(k);
      Inc(k);
    end;
    if k > aLen then
      k := aLen;
    aEnd := k;
  end
  else if vOpenQuoted then
  begin
    // JSON scalar: number, true, false, null
    aStart := j;
    k := j;
    while (k < aLen) and not CharInSet(P[k], [',', '}', ']', '{', '[', ' ', #9,
      #13, #10, '"', '''', '\']) do
      Inc(k);
    aEnd := k;
  end
  else if vColon then
  begin
    // header line: up to the line end
    aStart := j;
    k := j;
    while (k < aLen) and (P[k] <> #13) and (P[k] <> #10) do
      Inc(k);
    aEnd := k;
    while (aEnd > aStart) and ((P[aEnd - 1] = ' ') or (P[aEnd - 1] = #9)) do
      Dec(aEnd);
  end
  else
  begin
    // query string or form
    aStart := j;
    k := j;
    while (k < aLen) and not CharInSet(P[k], ['&', ' ', #9, #13, #10, '"', '''',
      '#', ';', ',', '<', '>']) do
      Inc(k);
    aEnd := k;
  end;
  if aAuth then
  begin
    // keep the scheme of "Bearer xxx", "Basic xxx"
    k := aStart;
    while (k < aEnd) and CharInSet(LowerAscii(P[k]), ['a' .. 'z']) do
      Inc(k);
    if (k > aStart) and (k < aEnd) and (P[k] = ' ') then
    begin
      while (k < aEnd) and (P[k] = ' ') do
        Inc(k);
      if k < aEnd then
        aStart := k;
    end;
  end;
  aNext := aEnd;
  Result := True;
end;

function sgcTraderRedact(const S: string): string;
var
  P, vDest: PChar;
  vLen, i, vWordEnd, vCopied, vKey, vStart, vEnd, vNext, vOut: Integer;
  vWrap, vMask, vBuf: string;

  procedure Add(aSrc: PChar; aCount: Integer);
  begin
    if aCount <= 0 then
      Exit;
    if vOut + aCount > Length(vBuf) then
    begin
      SetLength(vBuf, (vOut + aCount) * 2);
      vDest := PChar(vBuf);
    end;
    Move(aSrc^, vDest[vOut], aCount * SizeOf(Char));
    Inc(vOut, aCount);
  end;

begin
  vLen := Length(S);
  P := PChar(S);
  vCopied := 0;
  vOut := 0;
  vDest := nil;
  i := 0;
  while i < vLen do
  begin
    if not IsIdent(P[i]) then
    begin
      Inc(i);
      Continue;
    end;
    // a whole word: only its first character can start a key
    vWordEnd := i + 1;
    while (vWordEnd < vLen) and IsIdent(P[vWordEnd]) do
      Inc(vWordEnd);
    vKey := -1;
    if (vWordEnd - i >= GKeyMinLen) and (vWordEnd - i <= GKeyMaxLen) then
      vKey := MatchKey(P, i, vWordEnd - i);
    if (vKey >= 0) and FindValue(P, vLen, i, vWordEnd - i,
      vKey = CS_REDACT_AUTH, vStart, vEnd, vNext, vWrap) then
    begin
      if vEnd > vStart then
      begin
        if vDest = nil then
        begin
          SetLength(vBuf, vLen + 64);
          vDest := PChar(vBuf);
        end;
        Add(P + vCopied, vStart - vCopied);
        vMask := vWrap + CS_MASK + vWrap;
        Add(PChar(vMask), Length(vMask));
        vCopied := vEnd;
      end;
      i := vNext;
    end
    else
      i := vWordEnd;
  end;
  if vDest = nil then
    Exit(S);
  Add(P + vCopied, vLen - vCopied);
  SetLength(vBuf, vOut);
  Result := vBuf;
end;

initialization

InitRedactKeys;
GNullLog := TsgcTraderLog.CreateNull;

finalization

FreeAndNil(GNullLog);

end.
