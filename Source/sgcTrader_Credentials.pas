{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Credentials;

{$I sgcVer.inc}
// Exchange API keys in the Windows Credential Manager.
// Every entry is a CRED_TYPE_GENERIC credential persisted with
// CRED_PERSIST_LOCAL_MACHINE. TargetName is "<prefix><broker>:<profile>",
// UserName is the masked API key and CredentialBlob is the UTF-8 JSON of
// the three secret fields. Secrets never touch a file or a log, exception
// messages never contain a secret, and every temporary buffer that held a
// secret is zeroed after use (System.JSON internal buffers excepted).
// Thread safety: the class has no mutable state (the prefix is set once in
// the constructor), every method may be called from any thread.

interface

uses
  System.SysUtils, System.JSON, System.Generics.Collections,
  Winapi.Windows, Winapi.WinCred;

type
  EsgcTraderCredentials = class(Exception);

  TsgcTraderApiSecret = record
    ApiKey: string;
    ApiSecret: string;
    Passphrase: string;
  end;

  TsgcTraderCredentials = class
  private
    FTargetPrefix: string;
    function DoGetTargetName(const aBrokerId, aProfile: string): string;
  public
    constructor Create(const aTargetPrefix: string = 'sgcTrader:');
  public
    // Creates or overwrites the entry of aBrokerId:aProfile.
    procedure Save(const aBrokerId, aProfile: string;
      const aSecret: TsgcTraderApiSecret);
    // False when the entry does not exist.
    function TryLoad(const aBrokerId, aProfile: string;
      out aSecret: TsgcTraderApiSecret): Boolean;
    // False when the entry does not exist.
    function Delete(const aBrokerId, aProfile: string): Boolean;
    // Sorted "broker:profile" pairs under the prefix, optionally of one broker.
    function List(const aBrokerId: string = ''): TArray<string>;
  public
    // "abcd...wxyz" for strings of 16 or more characters, "****" for
    // shorter non empty strings, '' for ''. For logs and UI.
    class function MaskSecret(const S: string): string; static;
  public
    property TargetPrefix: string read FTargetPrefix;
  end;

implementation

const
  CS_SGC_JSON_API_KEY = 'apiKey';
  CS_SGC_JSON_API_SECRET = 'apiSecret';
  CS_SGC_JSON_PASSPHRASE = 'passphrase';
  CS_SGC_MASK = '****';
  CS_SGC_MASK_SEPARATOR = '...';
  CS_SGC_MASK_MIN_LENGTH = 16;
  CS_SGC_MASK_VISIBLE = 4;
  // winerror.h, not declared in Winapi.Windows
  ERROR_NOT_FOUND = 1168;

procedure DoWipeBytes(var aBytes: TBytes);
begin
  if Length(aBytes) > 0 then
    FillChar(aBytes[0], Length(aBytes), 0);
  aBytes := nil;
end;

procedure DoWipeCredentialBlob(const aCredential: PCREDENTIALW);
begin
  if (aCredential <> nil) and (aCredential^.CredentialBlob <> nil) and
    (aCredential^.CredentialBlobSize > 0) then
    FillChar(aCredential^.CredentialBlob^, aCredential^.CredentialBlobSize, 0);
end;

function DoGetField(const aObject: TJSONObject; const aName: string): string;
var
  vValue: TJSONValue;
begin
  Result := '';
  vValue := aObject.GetValue(aName);
  if vValue is TJSONString then
    Result := TJSONString(vValue).Value;
end;

procedure DoCheckBrokerId(const aBrokerId: string);
begin
  if (aBrokerId = '') or (Pos(':', aBrokerId) > 0) or (Pos('*', aBrokerId) > 0)
  then
    raise EsgcTraderCredentials.Create
      ('Invalid broker id: it must not be empty and must not contain ":" or "*".');
end;

constructor TsgcTraderCredentials.Create(const aTargetPrefix: string);
begin
  inherited Create;
  if (aTargetPrefix = '') or (Pos('*', aTargetPrefix) > 0) then
    raise EsgcTraderCredentials.Create
      ('Invalid target prefix: it must not be empty and must not contain "*".');
  FTargetPrefix := aTargetPrefix;
end;

function TsgcTraderCredentials.DoGetTargetName(const aBrokerId,
  aProfile: string): string;
begin
  DoCheckBrokerId(aBrokerId);
  if (aProfile = '') or (Pos('*', aProfile) > 0) then
    raise EsgcTraderCredentials.Create
      ('Invalid profile name: it must not be empty and must not contain "*".');
  Result := FTargetPrefix + aBrokerId + ':' + aProfile;
end;

procedure TsgcTraderCredentials.Save(const aBrokerId, aProfile: string;
  const aSecret: TsgcTraderApiSecret);
var
  vTarget, vUser: string;
  vJSON: TJSONObject;
  vBlob: TBytes;
  vSize: Integer;
  vCredential: CREDENTIALW;
begin
  vTarget := DoGetTargetName(aBrokerId, aProfile);
  vUser := MaskSecret(aSecret.ApiKey);
  vBlob := nil;
  try
    // ToBytes writes the JSON straight into vBlob (non ASCII characters are
    // escaped as \uXXXX, so the blob is valid UTF-8), no intermediate string.
    vJSON := TJSONObject.Create;
    try
      vJSON.AddPair(CS_SGC_JSON_API_KEY, aSecret.ApiKey);
      vJSON.AddPair(CS_SGC_JSON_API_SECRET, aSecret.ApiSecret);
      vJSON.AddPair(CS_SGC_JSON_PASSPHRASE, aSecret.Passphrase);
      SetLength(vBlob, vJSON.EstimatedByteSize);
      vSize := vJSON.ToBytes(vBlob, 0);
    finally
      vJSON.Free;
    end;
    if vSize > CRED_MAX_CREDENTIAL_BLOB_SIZE then
      raise EsgcTraderCredentials.CreateFmt
        ('The credential data of "%s" is too large: %d bytes, the Windows ' +
        'Credential Manager accepts at most %d bytes.',
        [vTarget, vSize, CRED_MAX_CREDENTIAL_BLOB_SIZE]);
    FillChar(vCredential, SizeOf(vCredential), 0);
    vCredential.&Type := CRED_TYPE_GENERIC;
    vCredential.TargetName := PChar(vTarget);
    vCredential.CredentialBlobSize := vSize;
    if vSize > 0 then
      vCredential.CredentialBlob := @vBlob[0];
    vCredential.Persist := CRED_PERSIST_LOCAL_MACHINE;
    if vUser <> '' then
      vCredential.UserName := PChar(vUser);
    if not CredWriteW(@vCredential, 0) then
      raise EsgcTraderCredentials.CreateFmt
        ('Cannot save the credential "%s": %s',
        [vTarget, SysErrorMessage(GetLastError)]);
  finally
    DoWipeBytes(vBlob);
  end;
end;

function TsgcTraderCredentials.TryLoad(const aBrokerId, aProfile: string;
  out aSecret: TsgcTraderApiSecret): Boolean;
var
  vTarget: string;
  vCredential: PCREDENTIALW;
  vBlob: TBytes;
  vValue: TJSONValue;
  vError: DWORD;
begin
  aSecret := Default (TsgcTraderApiSecret);
  vTarget := DoGetTargetName(aBrokerId, aProfile);
  vCredential := nil;
  if not CredReadW(PChar(vTarget), CRED_TYPE_GENERIC, 0, vCredential) then
  begin
    vError := GetLastError;
    if vError = ERROR_NOT_FOUND then
      Exit(False);
    raise EsgcTraderCredentials.CreateFmt('Cannot read the credential "%s": %s',
      [vTarget, SysErrorMessage(vError)]);
  end;
  vBlob := nil;
  try
    try
      if (vCredential^.CredentialBlob <> nil) and
        (vCredential^.CredentialBlobSize > 0) then
      begin
        SetLength(vBlob, vCredential^.CredentialBlobSize);
        Move(vCredential^.CredentialBlob^, vBlob[0], Length(vBlob));
      end;
    finally
      DoWipeCredentialBlob(vCredential);
      CredFree(vCredential);
    end;
    vValue := nil;
    if Length(vBlob) > 0 then
      vValue := TJSONObject.ParseJSONValue(vBlob, 0, True);
    try
      if not(vValue is TJSONObject) then
        raise EsgcTraderCredentials.CreateFmt
          ('The credential "%s" does not hold valid sgcTrader data.',
          [vTarget]);
      aSecret.ApiKey := DoGetField(TJSONObject(vValue), CS_SGC_JSON_API_KEY);
      aSecret.ApiSecret := DoGetField(TJSONObject(vValue),
        CS_SGC_JSON_API_SECRET);
      aSecret.Passphrase := DoGetField(TJSONObject(vValue),
        CS_SGC_JSON_PASSPHRASE);
      Result := True;
    finally
      vValue.Free;
    end;
  finally
    DoWipeBytes(vBlob);
  end;
end;

function TsgcTraderCredentials.Delete(const aBrokerId,
  aProfile: string): Boolean;
var
  vTarget: string;
  vError: DWORD;
begin
  vTarget := DoGetTargetName(aBrokerId, aProfile);
  Result := CredDeleteW(PChar(vTarget), CRED_TYPE_GENERIC, 0);
  if not Result then
  begin
    vError := GetLastError;
    if vError <> ERROR_NOT_FOUND then
      raise EsgcTraderCredentials.CreateFmt
        ('Cannot delete the credential "%s": %s',
        [vTarget, SysErrorMessage(vError)]);
  end;
end;

function TsgcTraderCredentials.List(const aBrokerId: string): TArray<string>;
var
  vFilter, vTarget: string;
  vCount, vError: DWORD;
  vItems: PPCREDENTIALW;
  vItem: PCREDENTIALW;
  vList: TList<string>;
  i: Integer;
begin
  Result := nil;
  if aBrokerId = '' then
    vFilter := FTargetPrefix + '*'
  else
  begin
    DoCheckBrokerId(aBrokerId);
    vFilter := FTargetPrefix + aBrokerId + ':*';
  end;
  vCount := 0;
  vItems := nil;
  if not CredEnumerateW(PChar(vFilter), 0, vCount, vItems) then
  begin
    vError := GetLastError;
    if vError = ERROR_NOT_FOUND then
      Exit;
    raise EsgcTraderCredentials.CreateFmt('Cannot list the credentials: %s',
      [SysErrorMessage(vError)]);
  end;
  try
    vList := TList<string>.Create;
    try
      for i := 0 to Integer(vCount) - 1 do
      begin
        vItem := PPCREDENTIALW(PByte(vItems) + i * SizeOf(PCREDENTIALW))^;
        DoWipeCredentialBlob(vItem);
        if (vItem = nil) or (vItem^.&Type <> CRED_TYPE_GENERIC) or
          (vItem^.TargetName = nil) then
          Continue;
        vTarget := vItem^.TargetName;
        if SameText(Copy(vTarget, 1, Length(FTargetPrefix)), FTargetPrefix) and
          (Length(vTarget) > Length(FTargetPrefix)) then
          vList.Add(Copy(vTarget, Length(FTargetPrefix) + 1, MaxInt));
      end;
      vList.Sort;
      Result := vList.ToArray;
    finally
      vList.Free;
    end;
  finally
    CredFree(vItems);
  end;
end;

class function TsgcTraderCredentials.MaskSecret(const S: string): string;
begin
  if S = '' then
    Result := ''
  else if Length(S) < CS_SGC_MASK_MIN_LENGTH then
    Result := CS_SGC_MASK
  else
    Result := Copy(S, 1, CS_SGC_MASK_VISIBLE) + CS_SGC_MASK_SEPARATOR +
      Copy(S, Length(S) - CS_SGC_MASK_VISIBLE + 1, CS_SGC_MASK_VISIBLE);
end;

end.
