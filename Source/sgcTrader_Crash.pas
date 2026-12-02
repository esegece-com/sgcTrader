{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Crash;

{$I sgcVer.inc}

interface

uses
  System.SysUtils, System.SyncObjs,
  // sgc
  sgcTrader_Clock;

type
  { Crash reports and unclean shutdown detection.

    Install(aFolder) creates <aFolder>\crash, writes <aFolder>\running.marker
    (pid and process start time) and sets the process unhandled exception
    filter. On an unhandled exception the filter writes
    crash\sgcTrader-<yyyymmdd-hhnnss>.dmp (minidump, dbghelp.dll loaded
    dynamically) and a .txt summary (exception code and address, thread id,
    time UTC, exe version), logs one Error line, flushes the log for at most
    2 s and lets the process terminate. A second report in the same second
    gets a -2, -3, ... suffix.

    WasUncleanShutdown is True when Install found a marker left by an
    earlier run. A marker that belongs to a process that is still running
    (same pid and same start time, so a second instance) does not count;
    that instance keeps the marker and MarkCleanShutdown of this one leaves
    it alone. Only the first installed instance of the process sets the
    exception filter; Destroy restores the previous one. Destroy does not
    delete the marker: call MarkCleanShutdown on a clean exit.

    Thread safety: Create, Install, MarkCleanShutdown and Destroy are called
    by the main thread. HandleException and WriteDump may be called from any
    thread. }
  TsgcTraderCrash = class
  private
    FLock: TCriticalSection;
    FTimeSource: TsgcTraderTimeSource;
    FFolder: string;
    FCrashFolder: string;
    FMarkerFile: string;
    FVersion: string;
    FInstalled: Boolean;
    FOwnsFilter: Boolean;
    FOwnsMarker: Boolean;
    FWasUnclean: Boolean;
    FPrevFilter: Pointer;
    procedure CheckMarker;
    function NewBaseName(aNowMs: Int64): string;
    function ReportHeader(const aTitle: string; aNowMs: Int64): string;
    function DumpTo(const aFileName: string; aInfo: Pointer): Boolean;
    procedure DoUnhandled(aInfo: Pointer);
  public
    { aTimeSource gives the report time (Int64 ms UTC epoch),
      sgcTraderUtcNowMs when nil }
    constructor Create(const aTimeSource: TsgcTraderTimeSource = nil);
    destructor Destroy; override;
    procedure Install(const aFolder: string);
    { deletes the marker written by Install }
    procedure MarkCleanShutdown;
    { minidump of the current process without exception information }
    function WriteDump(const aFileName: string): Boolean;
    { logs "<aContext>: <class>: <message>" as an Error line (the message
      passed through sgcTraderRedact) and, once installed, writes a .txt
      report without a dump. Never raises. For Application.OnException and
      thread wrappers. }
    procedure HandleException(E: Exception; const aContext: string);
    property WasUncleanShutdown: Boolean read FWasUnclean;
    property Installed: Boolean read FInstalled;
    property Folder: string read FFolder;
    property CrashFolder: string read FCrashFolder;
    property MarkerFileName: string read FMarkerFile;
    { exe file version "a.b.c.d", "unknown" without a version resource;
      read by Install }
    property AppVersion: string read FVersion;
  end;

  { reports an exception through the installed crash handler (Error line and
    .txt report), or only logs the Error line when none is installed. Never
    raises. For the worker threads of units that do not own the handler. }
procedure sgcTraderReportException(E: Exception; const aContext: string);

implementation

uses
  Winapi.Windows, System.Classes,
  // sgc
  sgcTrader_Log;

const
  CS_CRASH_FOLDER = 'crash';
  CS_MARKER_FILE = 'running.marker';
  CS_FILE_PREFIX = 'sgcTrader-';
  CS_LOAD_LIBRARY_SEARCH_SYSTEM32 = $00000800;
  CS_PROCESS_QUERY_LIMITED_INFORMATION = $1000;
  CS_EXCEPTION_CONTINUE_SEARCH = 0;
  CS_EXCEPTION_EXECUTE_HANDLER = 1;
  CS_FILETIME_UNIX_EPOCH = 116444736000000000;
  // MiniDumpWithUnloadedModules or MiniDumpWithThreadInfo
  CS_DUMP_TYPE = $00000020 or $00001000;
  CS_FILTER_WAIT_MS = 30000;
  CS_LOG_FLUSH_MS = 2000;
  CRLF = #13#10;

type
  TMiniDumpExceptionInformation = packed record
    ThreadId: DWORD;
    ExceptionPointers: Pointer;
    ClientPointers: BOOL;
  end;

  TMiniDumpWriteDump = function(hProcess: THandle; ProcessId: DWORD;
    hFile: THandle; DumpType: DWORD; ExceptionParam, UserStreamParam,
    CallbackParam: Pointer): BOOL; stdcall;

var
  GCrash: TsgcTraderCrash;
  GFilterEntered: Integer;
  GFilterDone: Integer;
  GMiniDumpWriteDump: Pointer;

function LoadMiniDumpWriteDump: Pointer;
var
  vLib: HMODULE;
begin
  Result := GMiniDumpWriteDump;
  if Result <> nil then
    Exit;
  vLib := LoadLibraryEx('dbghelp.dll', 0, CS_LOAD_LIBRARY_SEARCH_SYSTEM32);
  if vLib = 0 then
    Exit;
  Result := GetProcAddress(vLib, 'MiniDumpWriteDump');
  if Result = nil then
    FreeLibrary(vLib)
  else
    GMiniDumpWriteDump := Result; // dbghelp.dll stays loaded
end;

function ProcessStartMs(aProcess: THandle; out aMs: Int64): Boolean;
var
  vCreation, vExit, vKernel, vUser: TFileTime;
begin
  aMs := 0;
  Result := GetProcessTimes(aProcess, vCreation, vExit, vKernel, vUser);
  if Result then
    aMs := (((Int64(vCreation.dwHighDateTime) shl 32) or
      Int64(vCreation.dwLowDateTime)) - CS_FILETIME_UNIX_EPOCH) div 10000;
end;

{ True when the process aPid that started at aStartMs is still running }
function ProcessAlive(aPid: DWORD; aStartMs: Int64): Boolean;
var
  vProcess: THandle;
  vCode: DWORD;
  vStart: Int64;
begin
  if aPid = 0 then
    Exit(False);
  vProcess := OpenProcess(CS_PROCESS_QUERY_LIMITED_INFORMATION, False, aPid);
  if vProcess = 0 then
    // it exists but cannot be queried (elevated): assume it is running
    Exit(GetLastError = ERROR_ACCESS_DENIED);
  try
    Result := GetExitCodeProcess(vProcess, vCode) and (vCode = STILL_ACTIVE) and
      ProcessStartMs(vProcess, vStart) and (vStart = aStartMs);
  finally
    CloseHandle(vProcess);
  end;
end;

function ReadMarker(const aFileName: string; out aPid: DWORD;
  out aStartMs: Int64): Boolean;
var
  vList: TStringList;
begin
  aPid := 0;
  aStartMs := 0;
  vList := TStringList.Create;
  try
    try
      vList.LoadFromFile(aFileName, TEncoding.UTF8);
    except
      Exit(False);
    end;
    Result := TryStrToUInt(vList.Values['pid'], aPid) and
      TryStrToInt64(vList.Values['start'], aStartMs);
  finally
    vList.Free;
  end;
end;

procedure WriteTextFile(const aFileName, aText: string);
var
  vBytes: TBytes;
  vStream: TFileStream;
begin
  vBytes := TEncoding.UTF8.GetBytes(aText);
  vStream := TFileStream.Create(aFileName, fmCreate);
  try
    if Length(vBytes) > 0 then
      vStream.WriteBuffer(vBytes[0], Length(vBytes));
  finally
    vStream.Free;
  end;
end;

function ExeVersion: string;
var
  vName: string;
  vSize, vDummy: DWORD;
  vBuf: TBytes;
  vInfo: PVSFixedFileInfo;
  vLen: UINT;
begin
  Result := '';
  vName := GetModuleName(0);
  vSize := GetFileVersionInfoSize(PChar(vName), vDummy);
  if vSize = 0 then
    Exit;
  SetLength(vBuf, vSize);
  if GetFileVersionInfo(PChar(vName), 0, vSize, @vBuf[0]) and
    VerQueryValue(@vBuf[0], '\', Pointer(vInfo), vLen) and
    (vLen >= SizeOf(TVSFixedFileInfo)) then
    Result := Format('%d.%d.%d.%d', [HiWord(vInfo^.dwFileVersionMS),
      LoWord(vInfo^.dwFileVersionMS), HiWord(vInfo^.dwFileVersionLS),
      LoWord(vInfo^.dwFileVersionLS)]);
end;

function HexPointer(aPointer: Pointer): string;
begin
  Result := '0x' + IntToHex(UInt64(NativeUInt(aPointer)), SizeOf(Pointer) * 2);
end;

const
  CS_DELPHI_EXCEPTION = $0EEDFADE;

  { "<class>: <message>" of a raised Delphi object, '' when it cannot be read }
function DelphiExceptionText(aObject: TObject): string;
begin
  Result := '';
  try
    if aObject is Exception then
      Result := aObject.ClassName + ': ' +
        sgcTraderRedact(Exception(aObject).Message)
    else if aObject <> nil then
      Result := aObject.ClassName;
  except
    Result := '';
  end;
end;

function sgcTraderCrashFilter(aInfo: Pointer): Longint; stdcall;
var
  vCrash: TsgcTraderCrash;
  vWaited: Integer;
begin
  vCrash := GCrash;
  if vCrash = nil then
    Exit(CS_EXCEPTION_CONTINUE_SEARCH);
  if TInterlocked.Increment(GFilterEntered) = 1 then
  begin
    try
      vCrash.DoUnhandled(aInfo);
    except
      // nothing more can be done while the process goes down
    end;
    GFilterDone := 1;
  end
  else
  begin
    // another thread is writing the report: let it finish first
    vWaited := 0;
    while (GFilterDone = 0) and (vWaited < CS_FILTER_WAIT_MS) do
    begin
      Sleep(50);
      Inc(vWaited, 50);
    end;
  end;
  Result := CS_EXCEPTION_EXECUTE_HANDLER;
end;

{ TsgcTraderCrash }

constructor TsgcTraderCrash.Create(const aTimeSource: TsgcTraderTimeSource);
begin
  inherited Create;
  FLock := TCriticalSection.Create;
  if Assigned(aTimeSource) then
    FTimeSource := aTimeSource
  else
    FTimeSource := function: Int64 begin Result := sgcTraderUtcNowMs;
end;
FVersion := 'unknown';
end;

destructor TsgcTraderCrash.Destroy;
begin
  if FOwnsFilter then
  begin
    SetUnhandledExceptionFilter(FPrevFilter);
    TInterlocked.CompareExchange<TsgcTraderCrash>(GCrash, nil, Self);
  end;
  FLock.Free;
  inherited;
end;

procedure TsgcTraderCrash.Install(const aFolder: string);
begin
  if FInstalled then
    raise EInvalidOpException.Create('sgcTraderCrash: already installed');
  if aFolder = '' then
    raise EArgumentException.Create('sgcTraderCrash: Folder is empty');
  FFolder := ExcludeTrailingPathDelimiter(aFolder);
  FCrashFolder := FFolder + PathDelim + CS_CRASH_FOLDER;
  FMarkerFile := FFolder + PathDelim + CS_MARKER_FILE;
  ForceDirectories(FCrashFolder);
  FVersion := ExeVersion;
  if FVersion = '' then
    FVersion := 'unknown';
  LoadMiniDumpWriteDump;
  CheckMarker;
  if TInterlocked.CompareExchange<TsgcTraderCrash>(GCrash, Self, nil) = nil then
  begin
    FPrevFilter := SetUnhandledExceptionFilter(@sgcTraderCrashFilter);
    FOwnsFilter := True;
  end;
  FInstalled := True;
end;

procedure TsgcTraderCrash.CheckMarker;
var
  vPid: DWORD;
  vStart, vOwnStart: Int64;
begin
  FWasUnclean := False;
  FOwnsMarker := False;
  if FileExists(FMarkerFile) then
  begin
    if ReadMarker(FMarkerFile, vPid, vStart) and ProcessAlive(vPid, vStart) then
      Exit; // a running instance owns it: not a crash
    FWasUnclean := True;
  end;
  ProcessStartMs(GetCurrentProcess, vOwnStart);
  WriteTextFile(FMarkerFile, 'pid=' + IntToStr(Int64(GetCurrentProcessId)) +
    CRLF + 'start=' + IntToStr(vOwnStart) + CRLF + 'started=' +
    sgcTraderIsoUtc(vOwnStart) + CRLF);
  FOwnsMarker := True;
end;

procedure TsgcTraderCrash.MarkCleanShutdown;
begin
  if FOwnsMarker then
  begin
    System.SysUtils.DeleteFile(FMarkerFile);
    FOwnsMarker := False;
  end;
end;

function TsgcTraderCrash.NewBaseName(aNowMs: Int64): string;
var
  vBase: string;
  i: Integer;
begin
  vBase := FCrashFolder + PathDelim + CS_FILE_PREFIX +
    FormatDateTime('yyyymmdd"-"hhnnss', UnixDateDelta + aNowMs / MSecsPerDay);
  Result := vBase;
  i := 1;
  while FileExists(Result + '.txt') or FileExists(Result + '.dmp') do
  begin
    Inc(i);
    Result := vBase + '-' + IntToStr(i);
  end;
end;

function TsgcTraderCrash.ReportHeader(const aTitle: string;
  aNowMs: Int64): string;
begin
  Result := 'sgcTrader ' + aTitle + CRLF + 'Time (UTC): ' +
    sgcTraderIsoUtc(aNowMs) + CRLF + 'Version: ' + FVersion + CRLF +
    'Process id: ' + IntToStr(Int64(GetCurrentProcessId)) + CRLF + 'Thread id: '
    + IntToStr(Int64(GetCurrentThreadId)) + CRLF;
end;

function TsgcTraderCrash.DumpTo(const aFileName: string;
  aInfo: Pointer): Boolean;
var
  vProc, vParam: Pointer;
  vFile: THandle;
  vException: TMiniDumpExceptionInformation;
begin
  Result := False;
  vProc := LoadMiniDumpWriteDump;
  if vProc = nil then
    Exit;
  vFile := CreateFile(PChar(aFileName), GENERIC_WRITE, 0, nil, CREATE_ALWAYS,
    FILE_ATTRIBUTE_NORMAL, 0);
  if vFile = INVALID_HANDLE_VALUE then
    Exit;
  try
    vParam := nil;
    if aInfo <> nil then
    begin
      vException.ThreadId := GetCurrentThreadId;
      vException.ExceptionPointers := aInfo;
      vException.ClientPointers := False;
      vParam := @vException;
    end;
    Result := TMiniDumpWriteDump(vProc)(GetCurrentProcess, GetCurrentProcessId,
      vFile, CS_DUMP_TYPE, vParam, nil, nil);
  finally
    CloseHandle(vFile);
  end;
  if not Result then
    System.SysUtils.DeleteFile(aFileName);
end;

function TsgcTraderCrash.WriteDump(const aFileName: string): Boolean;
begin
  Result := DumpTo(aFileName, nil);
end;

procedure TsgcTraderCrash.DoUnhandled(aInfo: Pointer);
var
  vNow: Int64;
  vBase, vCode, vAddress, vText, vDelphi: string;
  vRecord: System.PExceptionRecord;
begin
  vNow := FTimeSource();
  vBase := NewBaseName(vNow);
  vRecord := PExceptionPointers(aInfo)^.ExceptionRecord;
  vCode := '0x' + IntToHex(UInt32(vRecord^.ExceptionCode), 8);
  vAddress := HexPointer(vRecord^.ExceptionAddress);
  vText := ReportHeader('unhandled exception', vNow) + 'Exception code: ' +
    vCode + CRLF + 'Exception address: ' + vAddress + CRLF + 'Image base: ' +
    HexPointer(Pointer(HInstance)) + CRLF;
  // a Delphi raise: the object and the raise address are the parameters
  vDelphi := '';
  if (UInt32(vRecord^.ExceptionCode) = CS_DELPHI_EXCEPTION) and
    (vRecord^.NumberParameters >= 2) then
  begin
    vDelphi := DelphiExceptionText(TObject(vRecord^.ExceptObject));
    vText := vText + 'Delphi exception: ' + vDelphi + CRLF + 'Raise address: ' +
      HexPointer(vRecord^.ExceptAddr) + CRLF;
  end;
  if DumpTo(vBase + '.dmp', aInfo) then
    vText := vText + 'Dump: ' + ExtractFileName(vBase) + '.dmp' + CRLF
  else
    vText := vText + 'Dump: not written' + CRLF;
  WriteTextFile(vBase + '.txt', vText);
  sgcTraderLog.Error('Crash', 'unhandled exception %s at %s, report %s',
    [vCode, vAddress, ExtractFileName(vBase)]);
  if vDelphi <> '' then
    sgcTraderLog.Error('Crash', 'unhandled %s, raised at %s',
      [vDelphi, HexPointer(vRecord^.ExceptAddr)]);
  sgcTraderLog.Flush(CS_LOG_FLUSH_MS);
end;

{$WARN SYMBOL_PLATFORM OFF}

procedure TsgcTraderCrash.HandleException(E: Exception; const aContext: string);
var
  vNow: Int64;
  vMessage, vText: string;
begin
  if E = nil then
    Exit;
  try
    vMessage := sgcTraderRedact(E.Message);
    sgcTraderLog.Error('Crash', '%s: %s: %s', [aContext, E.ClassName,
      vMessage]);
    if not FInstalled then
      Exit;
    vNow := FTimeSource();
    vText := ReportHeader('exception report', vNow) + 'Context: ' + aContext +
      CRLF + 'Exception class: ' + E.ClassName + CRLF + 'Message: ' +
      vMessage + CRLF;
    if (E is EExternal) and (EExternal(E).ExceptionRecord <> nil) then
      vText := vText + 'Exception code: 0x' +
        IntToHex(UInt32(EExternal(E).ExceptionRecord^.ExceptionCode), 8) + CRLF
        + 'Exception address: ' +
        HexPointer(EExternal(E).ExceptionRecord^.ExceptionAddress) + CRLF
    else if (ExceptObject = E) and (ExceptAddr <> nil) then
      vText := vText + 'Exception address: ' + HexPointer(ExceptAddr) + CRLF;
    FLock.Enter;
    try
      WriteTextFile(NewBaseName(vNow) + '.txt', vText);
    finally
      FLock.Leave;
    end;
  except
    // never raise from the exception handler
  end;
end;

{$WARN SYMBOL_PLATFORM ON}

procedure sgcTraderReportException(E: Exception; const aContext: string);
var
  vCrash: TsgcTraderCrash;
begin
  try
    vCrash := GCrash;
    if vCrash <> nil then
      vCrash.HandleException(E, aContext)
    else if E <> nil then
      sgcTraderLog.Error('Crash', '%s: %s: %s',
        [aContext, E.ClassName, sgcTraderRedact(E.Message)]);
  except
    // never raise from the exception handler
  end;
end;

end.
