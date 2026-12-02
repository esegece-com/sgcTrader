{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Settings;

{$I sgcVer.inc}
// Application settings in <folder>\settings.json, a JSON root object with
// "schema": 1. Values are read and written by dotted path ("ui.theme").
// Secrets are refused: a path whose last segment is or ends with "secret",
// "apisecret", "password", "passphrase", "privatekey" or "token" (case
// insensitive) cannot be set, keys belong in the Credential Manager only.
// Load falls back from settings.json to settings.json.bak to defaults and
// renames a corrupt settings.json to settings.json.bad-<yyyymmddhhnnss> (UTC,
// from the injectable time source). Save writes settings.json.tmp, flushes
// it, copies the previous good settings.json to settings.json.bak and
// replaces settings.json atomically with MoveFileEx.
// Thread safety: every public method takes the internal lock and may be
// called from any thread. Load and Save do file I/O under the lock.

interface

uses
  System.SysUtils, System.Classes, System.SyncObjs, System.JSON,
  System.IOUtils, System.DateUtils, Winapi.Windows;

type
  EsgcTraderSettings = class(Exception);

  TsgcTraderSettingsSource = (tssDefaults, tssFile, tssBackup);

  TsgcTraderSettings = class
  private
    FLock: TCriticalSection;
    FFolder: string;
    FRoot: TJSONObject;
    FLoadedFrom: TsgcTraderSettingsSource;
    FTimeSource: TFunc<Int64>;
    function GetLoadedFrom: TsgcTraderSettingsSource;
  private
    class function DoSplitPath(const aPath: string): TArray<string>; static;
    class function DoSetPath(const aPath: string): TArray<string>; static;
    class function DoNewRoot: TJSONObject; static;
    class function DoParseFile(const aFileName: string): TJSONObject; static;
    function DoFileName: string;
    function DoBadFileName(const aFileName: string): string;
    function DoFind(const aSegments: TArray<string>; aCount: Integer)
      : TJSONValue;
    procedure DoSet(const aPath: string; const aSegments: TArray<string>;
      aValue: TJSONValue);
  public
    // aFolder: the folder of settings.json, created on Save.
    // aTimeSource: Int64 ms UTC epoch, nil uses the system clock.
    constructor Create(const aFolder: string;
      const aTimeSource: TFunc<Int64> = nil);
    destructor Destroy; override;
  public
    procedure Load;
    procedure Save;
  public
    // A missing path or a value of another JSON type returns aDefault.
    function GetStr(const aPath: string; const aDefault: string = ''): string;
    function GetInt(const aPath: string; aDefault: Int64 = 0): Int64;
    function GetBool(const aPath: string; aDefault: Boolean = False): Boolean;
    function GetFloat(const aPath: string; aDefault: Double = 0): Double;
    // Missing intermediate objects are created; an intermediate that exists
    // and is not an object raises EsgcTraderSettings.
    procedure SetStr(const aPath, aValue: string);
    procedure SetInt(const aPath: string; aValue: Int64);
    procedure SetBool(const aPath: string; aValue: Boolean);
    procedure SetFloat(const aPath: string; aValue: Double);
    function Remove(const aPath: string): Boolean;
    function Exists(const aPath: string): Boolean;
  public
    property Folder: string read FFolder;
    property LoadedFrom: TsgcTraderSettingsSource read GetLoadedFrom;
  end;

implementation

const
  CS_SGC_SETTINGS_FILE = 'settings.json';
  CS_SGC_SETTINGS_TMP = '.tmp';
  CS_SGC_SETTINGS_BAK = '.bak';
  CS_SGC_SETTINGS_BAD = '.bad-';
  CS_SGC_SETTINGS_SCHEMA = 'schema';
  CS_SGC_SETTINGS_SCHEMA_VERSION = 1;
  CS_SGC_SETTINGS_INDENT = 2;
  CS_SGC_SETTINGS_FORBIDDEN: array [0 .. 5] of string = ('secret', 'apisecret',
    'password', 'passphrase', 'privatekey', 'token');

function DoSystemTime: Int64;
var
  vNow: TDateTime;
begin
  vNow := TTimeZone.Local.ToUniversalTime(Now);
  Result := DateTimeToUnix(vNow, True) * 1000 + MilliSecondOf(vNow);
end;

constructor TsgcTraderSettings.Create(const aFolder: string;
  const aTimeSource: TFunc<Int64>);
begin
  inherited Create;
  if aFolder = '' then
    raise EsgcTraderSettings.Create('The settings folder must not be empty.');
  FLock := TCriticalSection.Create;
  FFolder := ExcludeTrailingPathDelimiter(aFolder);
  if Assigned(aTimeSource) then
    FTimeSource := aTimeSource
  else
    FTimeSource := DoSystemTime;
  FRoot := DoNewRoot;
  FLoadedFrom := tssDefaults;
end;

destructor TsgcTraderSettings.Destroy;
begin
  FreeAndNil(FRoot);
  FreeAndNil(FLock);
  inherited;
end;

class function TsgcTraderSettings.DoNewRoot: TJSONObject;
begin
  Result := TJSONObject.Create;
  Result.AddPair(CS_SGC_SETTINGS_SCHEMA,
    TJSONNumber.Create(CS_SGC_SETTINGS_SCHEMA_VERSION));
end;

class function TsgcTraderSettings.DoSplitPath(const aPath: string)
  : TArray<string>;
var
  i: Integer;
begin
  if (aPath = '') or aPath.StartsWith('.') or aPath.EndsWith('.') then
    raise EsgcTraderSettings.CreateFmt('Invalid settings path "%s".', [aPath]);
  Result := aPath.Split(['.']);
  if Length(Result) = 0 then
    raise EsgcTraderSettings.CreateFmt('Invalid settings path "%s".', [aPath]);
  for i := 0 to High(Result) do
    if Result[i] = '' then
      raise EsgcTraderSettings.CreateFmt('Invalid settings path "%s".',
        [aPath]);
end;

class function TsgcTraderSettings.DoSetPath(const aPath: string)
  : TArray<string>;
var
  vLast: string;
  i: Integer;
begin
  Result := DoSplitPath(aPath);
  vLast := LowerCase(Result[High(Result)]);
  for i := Low(CS_SGC_SETTINGS_FORBIDDEN) to High(CS_SGC_SETTINGS_FORBIDDEN) do
    if vLast.EndsWith(CS_SGC_SETTINGS_FORBIDDEN[i]) then
      raise EsgcTraderSettings.CreateFmt
        ('The settings key "%s" is refused: API keys, secrets, passwords and ' +
        'tokens belong in the Windows Credential Manager, not in %s.',
        [aPath, CS_SGC_SETTINGS_FILE]);
end;

class function TsgcTraderSettings.DoParseFile(const aFileName: string)
  : TJSONObject;
var
  vBytes: TBytes;
  vOffset: Integer;
  vValue: TJSONValue;
begin
  Result := nil;
  vBytes := TFile.ReadAllBytes(aFileName);
  vOffset := 0;
  if (Length(vBytes) >= 3) and (vBytes[0] = $EF) and (vBytes[1] = $BB) and
    (vBytes[2] = $BF) then
    vOffset := 3;
  if Length(vBytes) <= vOffset then
    Exit;
  try
    vValue := TJSONObject.ParseJSONValue(vBytes, vOffset, True);
  except
    on EJSONException do
      vValue := nil;
    on EEncodingError do
      vValue := nil;
  end;
  if vValue is TJSONObject then
    Result := TJSONObject(vValue)
  else
    vValue.Free;
end;

function TsgcTraderSettings.DoFileName: string;
begin
  Result := IncludeTrailingPathDelimiter(FFolder) + CS_SGC_SETTINGS_FILE;
end;

function TsgcTraderSettings.DoBadFileName(const aFileName: string): string;
begin
  Result := aFileName + CS_SGC_SETTINGS_BAD + FormatDateTime('yyyymmddhhnnss',
    UnixToDateTime(FTimeSource() div 1000, True));
end;

function TsgcTraderSettings.DoFind(const aSegments: TArray<string>;
  aCount: Integer): TJSONValue;
var
  i: Integer;
begin
  Result := FRoot;
  for i := 0 to aCount - 1 do
  begin
    if not(Result is TJSONObject) then
      Exit(nil);
    Result := TJSONObject(Result).GetValue(aSegments[i]);
    if Result = nil then
      Exit;
  end;
end;

procedure TsgcTraderSettings.DoSet(const aPath: string;
  const aSegments: TArray<string>; aValue: TJSONValue);
var
  vObject, vChild: TJSONObject;
  vValue: TJSONValue;
  i: Integer;
begin
  // takes ownership of aValue
  try
    vObject := FRoot;
    for i := 0 to High(aSegments) - 1 do
    begin
      vValue := vObject.GetValue(aSegments[i]);
      if vValue = nil then
      begin
        vChild := TJSONObject.Create;
        vObject.AddPair(aSegments[i], vChild);
        vObject := vChild;
      end
      else if vValue is TJSONObject then
        vObject := TJSONObject(vValue)
      else
        raise EsgcTraderSettings.CreateFmt
          ('Cannot set "%s": "%s" exists and is not an object.',
          [aPath, aSegments[i]]);
    end;
    vObject.RemovePair(aSegments[High(aSegments)]).Free;
  except
    aValue.Free;
    raise;
  end;
  vObject.AddPair(aSegments[High(aSegments)], aValue);
end;

function TsgcTraderSettings.GetLoadedFrom: TsgcTraderSettingsSource;
begin
  FLock.Enter;
  try
    Result := FLoadedFrom;
  finally
    FLock.Leave;
  end;
end;

procedure TsgcTraderSettings.Load;
var
  vFile, vBak: string;
  vRoot: TJSONObject;
  vSource: TsgcTraderSettingsSource;
begin
  vFile := DoFileName;
  vBak := vFile + CS_SGC_SETTINGS_BAK;
  vRoot := nil;
  vSource := tssDefaults;
  FLock.Enter;
  try
    if FileExists(vFile) then
    begin
      vRoot := DoParseFile(vFile);
      if vRoot <> nil then
        vSource := tssFile
      else
      begin
        if not MoveFileEx(PChar(vFile), PChar(DoBadFileName(vFile)),
          MOVEFILE_REPLACE_EXISTING) then
          raise EsgcTraderSettings.CreateFmt
            ('Cannot rename the corrupt settings file "%s": %s',
            [vFile, SysErrorMessage(GetLastError)]);
        if FileExists(vBak) then
        begin
          vRoot := DoParseFile(vBak);
          if vRoot <> nil then
            vSource := tssBackup;
        end;
      end;
    end;
    if vRoot = nil then
      vRoot := DoNewRoot
    else if vRoot.GetValue(CS_SGC_SETTINGS_SCHEMA) = nil then
      vRoot.AddPair(CS_SGC_SETTINGS_SCHEMA,
        TJSONNumber.Create(CS_SGC_SETTINGS_SCHEMA_VERSION));
    FRoot.Free;
    FRoot := vRoot;
    FLoadedFrom := vSource;
  finally
    FLock.Leave;
  end;
end;

procedure TsgcTraderSettings.Save;
var
  vFile, vTmp, vBak: string;
  vBytes: TBytes;
  vStream: TFileStream;
  vPrevious: TJSONObject;
begin
  vFile := DoFileName;
  vTmp := vFile + CS_SGC_SETTINGS_TMP;
  vBak := vFile + CS_SGC_SETTINGS_BAK;
  FLock.Enter;
  try
    // TEncoding.UTF8.GetBytes writes no BOM
    vBytes := TEncoding.UTF8.GetBytes(FRoot.Format(CS_SGC_SETTINGS_INDENT));
    if not ForceDirectories(FFolder) then
      raise EsgcTraderSettings.CreateFmt('Cannot create the folder "%s".',
        [FFolder]);
    try
      vStream := TFileStream.Create(vTmp, fmCreate);
      try
        if Length(vBytes) > 0 then
          vStream.WriteBuffer(vBytes[0], Length(vBytes));
        if not FlushFileBuffers(vStream.Handle) then
          raise EsgcTraderSettings.CreateFmt('Cannot flush "%s": %s',
            [vTmp, SysErrorMessage(GetLastError)]);
      finally
        vStream.Free;
      end;
      // keep the previous file as .bak only when it is a good one
      if FileExists(vFile) then
      begin
        vPrevious := DoParseFile(vFile);
        if vPrevious <> nil then
        begin
          vPrevious.Free;
          if not CopyFile(PChar(vFile), PChar(vBak), False) then
            raise EsgcTraderSettings.CreateFmt('Cannot write "%s": %s',
              [vBak, SysErrorMessage(GetLastError)]);
        end;
      end;
      if not MoveFileEx(PChar(vTmp), PChar(vFile), MOVEFILE_REPLACE_EXISTING or
        MOVEFILE_WRITE_THROUGH) then
        raise EsgcTraderSettings.CreateFmt('Cannot replace "%s": %s',
          [vFile, SysErrorMessage(GetLastError)]);
    except
      System.SysUtils.DeleteFile(vTmp);
      raise;
    end;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderSettings.GetStr(const aPath: string;
  const aDefault: string): string;
var
  vSegments: TArray<string>;
  vValue: TJSONValue;
begin
  vSegments := DoSplitPath(aPath);
  FLock.Enter;
  try
    vValue := DoFind(vSegments, Length(vSegments));
    // TJSONNumber descends from TJSONString
    if (vValue is TJSONString) and not(vValue is TJSONNumber) and not vValue.Null
    then
      Result := TJSONString(vValue).Value
    else
      Result := aDefault;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderSettings.GetInt(const aPath: string; aDefault: Int64): Int64;
var
  vSegments: TArray<string>;
  vValue: TJSONValue;
begin
  vSegments := DoSplitPath(aPath);
  FLock.Enter;
  try
    vValue := DoFind(vSegments, Length(vSegments));
    if not(vValue is TJSONNumber) or
      not TryStrToInt64(TJSONNumber(vValue).Value, Result) then
      Result := aDefault;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderSettings.GetBool(const aPath: string;
  aDefault: Boolean): Boolean;
var
  vSegments: TArray<string>;
  vValue: TJSONValue;
begin
  vSegments := DoSplitPath(aPath);
  FLock.Enter;
  try
    vValue := DoFind(vSegments, Length(vSegments));
    if vValue is TJSONBool then
      Result := TJSONBool(vValue).AsBoolean
    else
      Result := aDefault;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderSettings.GetFloat(const aPath: string;
  aDefault: Double): Double;
var
  vSegments: TArray<string>;
  vValue: TJSONValue;
begin
  vSegments := DoSplitPath(aPath);
  FLock.Enter;
  try
    vValue := DoFind(vSegments, Length(vSegments));
    if vValue is TJSONNumber then
      Result := TJSONNumber(vValue).AsDouble
    else
      Result := aDefault;
  finally
    FLock.Leave;
  end;
end;

procedure TsgcTraderSettings.SetStr(const aPath, aValue: string);
var
  vSegments: TArray<string>;
begin
  vSegments := DoSetPath(aPath);
  FLock.Enter;
  try
    DoSet(aPath, vSegments, TJSONString.Create(aValue));
  finally
    FLock.Leave;
  end;
end;

procedure TsgcTraderSettings.SetInt(const aPath: string; aValue: Int64);
var
  vSegments: TArray<string>;
begin
  vSegments := DoSetPath(aPath);
  FLock.Enter;
  try
    DoSet(aPath, vSegments, TJSONNumber.Create(aValue));
  finally
    FLock.Leave;
  end;
end;

procedure TsgcTraderSettings.SetBool(const aPath: string; aValue: Boolean);
var
  vSegments: TArray<string>;
begin
  vSegments := DoSetPath(aPath);
  FLock.Enter;
  try
    DoSet(aPath, vSegments, TJSONBool.Create(aValue));
  finally
    FLock.Leave;
  end;
end;

procedure TsgcTraderSettings.SetFloat(const aPath: string; aValue: Double);
var
  vSegments: TArray<string>;
begin
  vSegments := DoSetPath(aPath);
  FLock.Enter;
  try
    DoSet(aPath, vSegments, TJSONNumber.Create(aValue));
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderSettings.Remove(const aPath: string): Boolean;
var
  vSegments: TArray<string>;
  vParent: TJSONValue;
  vPair: TJSONPair;
begin
  vSegments := DoSplitPath(aPath);
  FLock.Enter;
  try
    Result := False;
    vParent := DoFind(vSegments, High(vSegments));
    if vParent is TJSONObject then
    begin
      vPair := TJSONObject(vParent).RemovePair(vSegments[High(vSegments)]);
      Result := vPair <> nil;
      vPair.Free;
    end;
  finally
    FLock.Leave;
  end;
end;

function TsgcTraderSettings.Exists(const aPath: string): Boolean;
var
  vSegments: TArray<string>;
begin
  vSegments := DoSplitPath(aPath);
  FLock.Enter;
  try
    Result := DoFind(vSegments, Length(vSegments)) <> nil;
  finally
    FLock.Leave;
  end;
end;

end.
