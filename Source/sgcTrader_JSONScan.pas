{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

// sgcTrader_JSONScan: forward only JSON scanner for hot path market data
// (books, trades, tickers, klines). Cold paths use System.JSON.
//
// TsgcTraderJSONScan is a record cursor over [aText, aText + aLen). It
// never reads outside that range, never allocates on the heap and never
// raises: malformed input (bad syntax, truncation, trailing data, values
// nested deeper than CS_SGC_TRADER_JSONSCAN_MAX_DEPTH, numbers out of range)
// makes the call return False or jssError, and the caller drops the message.
// The text must stay alive and unchanged while ranges taken from it are used.
// A scanner is used by one thread at a time.
//
// Navigation
// * Init(aText, aLen) or Init(aString), then BeginObject / BeginArray.
// * NextMember(vFirst, vKey) and NextElement(vFirst) return jssItem for each
// member or element, jssEnd after the closing bracket, jssError otherwise.
// * Set vFirst := True before the loop. After jssItem the caller must consume
// the value exactly once: a Read* call, SkipValue, or a nested Begin* loop.
// * Finish returns True when only whitespace follows the root value.
//
// Values as ranges (no copy)
// * ReadString: a JSON string, the range holds the raw text between the
// quotes and Escaped is True when it contains backslash escapes.
// * ReadNumber: a JSON number, as written.
// * ReadText: a string or a number, whichever is there (exchanges send
// prices both ways).
// * ReadInt64 and ReadBoolean decode in place; ReadInt64 accepts "123" too.
// * A key range from NextMember is already unescaped (escaped keys up to
// CS_SGC_TRADER_JSONSCAN_KEY_MAX chars are decoded into the scanner) and is
// valid until the next NextMember call: test it with Len, Text[i], Match.
//
// TsgcTraderJSONScanRange
// * Match(aValue): compares the unescaped content, no string is built.
// * Unescape(aDest, aCapacity, aLen): unescapes into a caller buffer.
// * ToString: unescaped copy as a string (allocates, call it only when needed).
// * TryToInt64, TryToTicks, TryToDecimal, TryToDouble: see the conversions.
//
// Conversions (also as functions over PChar + length)
// * sgcTraderJSONScanToInt64: optional '-', digits only.
// * sgcTraderJSONScanToTicks: exact decimal to Int64 ticks or lots of a
// TsgcTraderJSONScanGrid ("97342.15" on grid "0.01" gives 9734215). No
// floats; False for off grid values, overflow, exponents and forms such
// as ".5", "5.", "+1" or "1.2.3".
// * sgcTraderJSONScanToDecimal: exact TsgcTraderDecimal, normalized like
// TsgcTraderDecimal.TryParse, accepts a JSON exponent, False when the
// value needs more than 18 decimals or overflows.
// * sgcTraderJSONScanToDouble: Double for display fields only.
// * TsgcTraderJSONScanGrid.Init takes the step as text ("0.01", "0.10", "10")
// or as a TsgcTraderDecimal; init it once per instrument, not per message.
//
// Example: one Binance depth update into TsgcTraderBookLevel arrays (the
// arrays are preallocated by the caller, a message with more levels is
// rejected; the same code is compiled and run by sgcTraderTests_JSONScan).
//
// | function ReadLevels(var aScan: TsgcTraderJSONScan;
// |   const aPrice, aQty: TsgcTraderJSONScanGrid;
// |   var aLevels: array of TsgcTraderBookLevel; out aCount: Integer): Boolean;
// | var
// |   vFirst, vField: Boolean;
// |   vText: TsgcTraderJSONScanRange;
// | begin
// |   Result := False;
// |   aCount := 0;
// |   if not aScan.BeginArray then
// |     Exit;
// |   vFirst := True;
// |   repeat
// |     case aScan.NextElement(vFirst) of
// |       jssError:
// |         Exit;
// |       jssEnd:
// |         Break;
// |     end;
// |     if (aCount > High(aLevels)) or not aScan.BeginArray then
// |       Exit;
// |     vField := True;
// |     if (aScan.NextElement(vField) <> jssItem) or
// |       not aScan.ReadText(vText) or
// |       not vText.TryToTicks(aPrice, aLevels[aCount].PriceTicks) then
// |       Exit;
// |     if (aScan.NextElement(vField) <> jssItem) or
// |       not aScan.ReadText(vText) or
// |       not vText.TryToTicks(aQty, aLevels[aCount].QtyLots) then
// |       Exit;
// |     if aScan.NextElement(vField) <> jssEnd then
// |       Exit;
// |     Inc(aCount);
// |   until False;
// |   Result := True;
// | end;
// |
// | function ParseDepth(const aMessage: string;
// |   const aPrice, aQty: TsgcTraderJSONScanGrid;
// |   var aBids, aAsks: array of TsgcTraderBookLevel;
// |   out aBidCount, aAskCount: Integer; out aFinalId: Int64): Boolean;
// | var
// |   vScan: TsgcTraderJSONScan;
// |   vKey: TsgcTraderJSONScanRange;
// |   vFirst, vOK: Boolean;
// | begin
// |   Result := False;
// |   aBidCount := 0;
// |   aAskCount := 0;
// |   aFinalId := 0;
// |   vScan.Init(aMessage);
// |   if not vScan.BeginObject then
// |     Exit;
// |   vFirst := True;
// |   repeat
// |     case vScan.NextMember(vFirst, vKey) of
// |       jssError:
// |         Exit;
// |       jssEnd:
// |         Break;
// |     end;
// |     if vKey.Match('b') then
// |       vOK := ReadLevels(vScan, aPrice, aQty, aBids, aBidCount)
// |     else if vKey.Match('a') then
// |       vOK := ReadLevels(vScan, aPrice, aQty, aAsks, aAskCount)
// |     else if vKey.Match('u') then
// |       vOK := vScan.ReadInt64(aFinalId)
// |     else
// |       vOK := vScan.SkipValue;
// |     if not vOK then
// |       Exit;
// |   until False;
// |   Result := vScan.Finish;
// | end;

unit sgcTrader_JSONScan;

{$I sgcVer.inc}

interface

uses
  System.SysUtils,
  // sgc
  sgcTrader_Decimal;

const
  CS_SGC_TRADER_JSONSCAN_MAX_DEPTH = 32;
  CS_SGC_TRADER_JSONSCAN_KEY_MAX = 32;

type
  TsgcTraderJSONScanStep = (jssItem, jssEnd, jssError);

  { exact decimal grid: ticks = value * 10^Decimals / Step }
  TsgcTraderJSONScanGrid = record
    Decimals: Integer;
    Step: Int64;
    function Init(const aStep: string): Boolean; overload;
    function Init(const aStep: TsgcTraderDecimal): Boolean; overload;
  end;

  { a slice of the scanned text, Escaped only for strings with escapes }
  TsgcTraderJSONScanRange = record
    Text: PChar;
    Len: Integer;
    Escaped: Boolean;
    function Match(const aValue: string): Boolean;
    function Unescape(aDest: PChar; aCapacity: Integer;
      out aLen: Integer): Boolean;
    function ToString: string;
    function TryToInt64(out aValue: Int64): Boolean;
    function TryToTicks(const aGrid: TsgcTraderJSONScanGrid;
      out aValue: Int64): Boolean;
    function TryToDecimal(out aValue: TsgcTraderDecimal): Boolean;
    function TryToDouble(out aValue: Double): Boolean;
  end;

  TsgcTraderJSONScan = record
  private
    FCur: PChar;
    FEnd: PChar;
    FKey: array [0 .. CS_SGC_TRADER_JSONSCAN_KEY_MAX - 1] of Char;
    procedure SkipSpaces; inline;
    function MatchLiteral(const aLiteral: string): Boolean;
    function ScanString(out aValue: TsgcTraderJSONScanRange): Boolean;
    function ScanNumber(out aValue: TsgcTraderJSONScanRange): Boolean;
    function SkipValueDepth(aDepth: Integer): Boolean;
  public
    procedure Init(aText: PChar; aLen: Integer); overload;
    procedure Init(const aText: string); overload;
    function BeginObject: Boolean;
    function BeginArray: Boolean;
    function NextMember(var aFirst: Boolean; out aKey: TsgcTraderJSONScanRange)
      : TsgcTraderJSONScanStep;
    function NextElement(var aFirst: Boolean): TsgcTraderJSONScanStep;
    function ReadString(out aValue: TsgcTraderJSONScanRange): Boolean;
    function ReadNumber(out aValue: TsgcTraderJSONScanRange): Boolean;
    function ReadText(out aValue: TsgcTraderJSONScanRange): Boolean;
    function ReadInt64(out aValue: Int64): Boolean;
    function ReadBoolean(out aValue: Boolean): Boolean;
    function SkipValue: Boolean;
    function Finish: Boolean;
  end;

function sgcTraderJSONScanToInt64(aText: PChar; aLen: Integer;
  out aValue: Int64): Boolean;
function sgcTraderJSONScanToTicks(aText: PChar; aLen: Integer;
  const aGrid: TsgcTraderJSONScanGrid; out aValue: Int64): Boolean;
function sgcTraderJSONScanToDecimal(aText: PChar; aLen: Integer;
  out aValue: TsgcTraderDecimal): Boolean;
function sgcTraderJSONScanToDouble(aText: PChar; aLen: Integer;
  out aValue: Double): Boolean;

implementation

const
  CS_PLAIN_MAX = 64;
  CS_EXP_MAX = 100000;
  CS_POW10: array [0 .. 18] of Int64 = (1, 10, 100, 1000, 10000, 100000,
    1000000, 10000000, 100000000, 1000000000, 10000000000, 100000000000,
    1000000000000, 10000000000000, 100000000000000, 1000000000000000,
    10000000000000000, 100000000000000000, 1000000000000000000);
  CS_POW10_DOUBLE: array [0 .. 22] of Double = (1E0, 1E1, 1E2, 1E3, 1E4, 1E5,
    1E6, 1E7, 1E8, 1E9, 1E10, 1E11, 1E12, 1E13, 1E14, 1E15, 1E16, 1E17, 1E18,
    1E19, 1E20, 1E21, 1E22);

type
  { the parts of ['-'] digits ['.' digits] [e ['+'|'-'] digits] }
  TsgcTraderJSONScanNumber = record
    Negative: Boolean;
    Mantissa: UInt64;
    { significant digits held in Mantissa }
    Digits: Integer;
    { value = Mantissa * 10^Exponent, digits beyond 19 are dropped }
    Exponent: Integer;
    Exact: Boolean;
  end;

function DoHex4(aText: PChar; out aCode: Integer): Boolean;
var
  i, vDigit: Integer;
begin
  Result := False;
  aCode := 0;
  for i := 0 to 3 do
  begin
    case aText[i] of
      '0' .. '9':
        vDigit := Ord(aText[i]) - Ord('0');
      'a' .. 'f':
        vDigit := Ord(aText[i]) - Ord('a') + 10;
      'A' .. 'F':
        vDigit := Ord(aText[i]) - Ord('A') + 10;
    else
      Exit;
    end;
    aCode := (aCode shl 4) or vDigit;
  end;
  Result := True;
end;

// ... decodes the char at aCur, aCur moves past it (an escape is 2 or 6 chars)
function DoNextChar(var aCur: PChar; aEnd: PChar; out aChar: Char): Boolean;
var
  vCode: Integer;
begin
  Result := False;
  if aCur >= aEnd then
    Exit;
  aChar := aCur^;
  Inc(aCur);
  if aChar <> '\' then
  begin
    Result := True;
    Exit;
  end;
  if aCur >= aEnd then
    Exit;
  case aCur^ of
    '"', '\', '/':
      aChar := aCur^;
    'b':
      aChar := #8;
    'f':
      aChar := #12;
    'n':
      aChar := #10;
    'r':
      aChar := #13;
    't':
      aChar := #9;
    'u':
      begin
        if (aEnd - aCur < 5) or not DoHex4(aCur + 1, vCode) then
          Exit;
        aChar := Char(vCode);
        Inc(aCur, 4);
      end;
  else
    Exit;
  end;
  Inc(aCur);
  Result := True;
end;

function DoParseNumber(aText: PChar; aLen: Integer;
  out aNumber: TsgcTraderJSONScanNumber): Boolean;
var
  i, vDigit, vFracDigits, vExp: Integer;
  vDot, vExpNegative: Boolean;
begin
  Result := False;
  aNumber.Negative := False;
  aNumber.Mantissa := 0;
  aNumber.Digits := 0;
  aNumber.Exponent := 0;
  aNumber.Exact := True;
  if (aText = nil) or (aLen <= 0) then
    Exit;
  i := 0;
  if aText[0] = '-' then
  begin
    aNumber.Negative := True;
    i := 1;
  end;
  vDot := False;
  vFracDigits := 0;
  // ... integer and fraction digits
  if (i >= aLen) or (aText[i] < '0') or (aText[i] > '9') then
    Exit;
  while i < aLen do
  begin
    if aText[i] = '.' then
    begin
      if vDot then
        Exit;
      vDot := True;
      Inc(i);
      if (i >= aLen) or (aText[i] < '0') or (aText[i] > '9') then
        Exit;
      Continue;
    end;
    if (aText[i] < '0') or (aText[i] > '9') then
      Break;
    vDigit := Ord(aText[i]) - Ord('0');
    if vDot then
      Inc(vFracDigits);
    if (aNumber.Digits = 0) and (vDigit = 0) then
      // ... leading zeros carry no digit
    else if aNumber.Digits < 19 then
    begin
      aNumber.Mantissa := aNumber.Mantissa * 10 + UInt64(vDigit);
      Inc(aNumber.Digits);
    end
    else
    begin
      // ... a dropped integer digit still scales the value
      if not vDot then
        Inc(aNumber.Exponent);
      if vDigit <> 0 then
        aNumber.Exact := False;
      if vDot then
        Dec(vFracDigits);
    end;
    Inc(i);
  end;
  // ... optional exponent
  vExp := 0;
  if (i < aLen) and ((aText[i] = 'e') or (aText[i] = 'E')) then
  begin
    Inc(i);
    vExpNegative := False;
    if (i < aLen) and ((aText[i] = '+') or (aText[i] = '-')) then
    begin
      vExpNegative := aText[i] = '-';
      Inc(i);
    end;
    if i >= aLen then
      Exit;
    while i < aLen do
    begin
      if (aText[i] < '0') or (aText[i] > '9') then
        Exit;
      if vExp < CS_EXP_MAX then
        vExp := vExp * 10 + Ord(aText[i]) - Ord('0');
      Inc(i);
    end;
    if vExpNegative then
      vExp := -vExp;
  end;
  if i < aLen then
    Exit;
  aNumber.Exponent := aNumber.Exponent - vFracDigits + vExp;
  Result := True;
end;

function sgcTraderJSONScanToInt64(aText: PChar; aLen: Integer;
  out aValue: Int64): Boolean;
var
  i, vDigit: Integer;
  vNegative: Boolean;
  vAcc: Int64;
begin
  Result := False;
  aValue := 0;
  if (aText = nil) or (aLen <= 0) then
    Exit;
  i := 0;
  vNegative := aText[0] = '-';
  if vNegative then
    i := 1;
  if i >= aLen then
    Exit;
  vAcc := 0;
  while i < aLen do
  begin
    if (aText[i] < '0') or (aText[i] > '9') then
      Exit;
    vDigit := Ord(aText[i]) - Ord('0');
    if vAcc > (High(Int64) - vDigit) div 10 then
      Exit;
    vAcc := vAcc * 10 + vDigit;
    Inc(i);
  end;
  if vNegative then
    vAcc := -vAcc;
  aValue := vAcc;
  Result := True;
end;

function sgcTraderJSONScanToTicks(aText: PChar; aLen: Integer;
  const aGrid: TsgcTraderJSONScanGrid; out aValue: Int64): Boolean;
var
  i, vDigit, vIntDigits, vFracDigits: Integer;
  vNegative, vDot: Boolean;
  vAcc: Int64;
begin
  Result := False;
  aValue := 0;
  if (aText = nil) or (aLen <= 0) or (aGrid.Step <= 0) or (aGrid.Decimals < 0)
  then
    Exit;
  i := 0;
  vNegative := aText[0] = '-';
  if vNegative then
    i := 1;
  vAcc := 0;
  vDot := False;
  vIntDigits := 0;
  vFracDigits := 0;
  while i < aLen do
  begin
    if aText[i] = '.' then
    begin
      if vDot or (vIntDigits = 0) then
        Exit;
      vDot := True;
    end
    else if (aText[i] >= '0') and (aText[i] <= '9') then
    begin
      vDigit := Ord(aText[i]) - Ord('0');
      if vDot then
        Inc(vFracDigits)
      else
        Inc(vIntDigits);
      if vDot and (vFracDigits > aGrid.Decimals) then
      begin
        // ... a digit finer than the grid is only valid when it is zero
        if vDigit <> 0 then
          Exit;
      end
      else
      begin
        if vAcc > (High(Int64) - vDigit) div 10 then
          Exit;
        vAcc := vAcc * 10 + vDigit;
      end;
    end
    else
      Exit;
    Inc(i);
  end;
  if (vIntDigits = 0) or (vDot and (vFracDigits = 0)) then
    Exit;
  // ... pad the fraction up to the decimals of the grid
  while vFracDigits < aGrid.Decimals do
  begin
    if vAcc > High(Int64) div 10 then
      Exit;
    vAcc := vAcc * 10;
    Inc(vFracDigits);
  end;
  if vAcc mod aGrid.Step <> 0 then
    Exit;
  vAcc := vAcc div aGrid.Step;
  if vNegative then
    vAcc := -vAcc;
  aValue := vAcc;
  Result := True;
end;

function sgcTraderJSONScanToDecimal(aText: PChar; aLen: Integer;
  out aValue: TsgcTraderDecimal): Boolean;
var
  vNumber: TsgcTraderJSONScanNumber;
  vMantissa: UInt64;
  vExponent: Integer;
begin
  Result := False;
  aValue := TsgcTraderDecimal.Zero;
  if not DoParseNumber(aText, aLen, vNumber) or not vNumber.Exact then
    Exit;
  vMantissa := vNumber.Mantissa;
  vExponent := vNumber.Exponent;
  if vMantissa = 0 then
  begin
    Result := True;
    Exit;
  end;
  // ... normalized like TryParse: no trailing zeros in the mantissa
  while vMantissa mod 10 = 0 do
  begin
    vMantissa := vMantissa div 10;
    Inc(vExponent);
  end;
  if vMantissa > UInt64(High(Int64)) then
    Exit;
  if vExponent > 0 then
  begin
    if (vExponent > 18) or
      (vMantissa > UInt64(High(Int64) div CS_POW10[vExponent])) then
      Exit;
    vMantissa := vMantissa * UInt64(CS_POW10[vExponent]);
    vExponent := 0;
  end
  else if vExponent < -18 then
    Exit;
  if vNumber.Negative then
    aValue := TsgcTraderDecimal.Create(-Int64(vMantissa), -vExponent)
  else
    aValue := TsgcTraderDecimal.Create(Int64(vMantissa), -vExponent);
  Result := True;
end;

function sgcTraderJSONScanToDouble(aText: PChar; aLen: Integer;
  out aValue: Double): Boolean;
var
  vNumber: TsgcTraderJSONScanNumber;
  vExponent: Integer;
  vValue: Double;
begin
  Result := False;
  aValue := 0;
  if not DoParseNumber(aText, aLen, vNumber) then
    Exit;
  vValue := 0;
  if vNumber.Mantissa <> 0 then
  begin
    vExponent := vNumber.Exponent;
    // ... the leading digit sits at 10^(Digits - 1 + Exponent)
    if vNumber.Digits - 1 + vExponent > 307 then
      Exit;
    if vNumber.Digits - 1 + vExponent >= -330 then
    begin
      vValue := vNumber.Mantissa;
      while vExponent > 22 do
      begin
        vValue := vValue * CS_POW10_DOUBLE[22];
        Dec(vExponent, 22);
      end;
      while vExponent < -22 do
      begin
        vValue := vValue / CS_POW10_DOUBLE[22];
        Inc(vExponent, 22);
      end;
      if vExponent >= 0 then
        vValue := vValue * CS_POW10_DOUBLE[vExponent]
      else
        vValue := vValue / CS_POW10_DOUBLE[-vExponent];
    end;
  end;
  if vNumber.Negative then
    vValue := -vValue;
  aValue := vValue;
  Result := True;
end;

{ TsgcTraderJSONScanGrid }

function TsgcTraderJSONScanGrid.Init(const aStep: string): Boolean;
var
  vText: PChar;
  vLen, vDot, i: Integer;
  vUnit: TsgcTraderJSONScanGrid;
  vStep: Int64;
begin
  Result := False;
  Decimals := 0;
  Step := 0;
  vText := PChar(aStep);
  vLen := Length(aStep);
  vDot := -1;
  for i := 0 to vLen - 1 do
    if vText[i] = '.' then
    begin
      vDot := i;
      Break;
    end;
  // ... "0.10" is the same grid as "0.1", trailing zeros are dropped
  if vDot >= 0 then
  begin
    while (vLen > vDot + 1) and (vText[vLen - 1] = '0') do
      Dec(vLen);
    if vLen = vDot + 1 then
    begin
      vLen := vDot;
      vDot := -1;
    end;
  end;
  if vDot >= 0 then
    vUnit.Decimals := vLen - vDot - 1
  else
    vUnit.Decimals := 0;
  vUnit.Step := 1;
  if not sgcTraderJSONScanToTicks(vText, vLen, vUnit, vStep) or (vStep <= 0)
  then
    Exit;
  Decimals := vUnit.Decimals;
  Step := vStep;
  Result := True;
end;

function TsgcTraderJSONScanGrid.Init(const aStep: TsgcTraderDecimal): Boolean;
var
  vMantissa: Int64;
  vScale: Integer;
begin
  Result := False;
  Decimals := 0;
  Step := 0;
  vMantissa := aStep.Mantissa;
  vScale := aStep.Scale;
  if (vMantissa <= 0) or (vScale > 18) then
    Exit;
  while (vScale > 0) and (vMantissa mod 10 = 0) do
  begin
    vMantissa := vMantissa div 10;
    Dec(vScale);
  end;
  Decimals := vScale;
  Step := vMantissa;
  Result := True;
end;

{ TsgcTraderJSONScanRange }

function TsgcTraderJSONScanRange.Match(const aValue: string): Boolean;
var
  vCur, vEnd: PChar;
  vChar: Char;
  i: Integer;
begin
  if not Escaped then
  begin
    Result := (Len = Length(aValue)) and
      ((Len = 0) or CompareMem(Text, Pointer(aValue), Len * SizeOf(Char)));
    Exit;
  end;
  Result := False;
  vCur := Text;
  vEnd := Text + Len;
  i := 1;
  while vCur < vEnd do
  begin
    if (i > Length(aValue)) or not DoNextChar(vCur, vEnd, vChar) or
      (vChar <> aValue[i]) then
      Exit;
    Inc(i);
  end;
  Result := i = Length(aValue) + 1;
end;

function TsgcTraderJSONScanRange.Unescape(aDest: PChar; aCapacity: Integer;
  out aLen: Integer): Boolean;
var
  vCur, vEnd: PChar;
  vChar: Char;
begin
  Result := False;
  aLen := 0;
  if Len < 0 then
    Exit;
  if not Escaped then
  begin
    if Len > aCapacity then
      Exit;
    if Len > 0 then
      Move(Text^, aDest^, Len * SizeOf(Char));
    aLen := Len;
    Result := True;
    Exit;
  end;
  vCur := Text;
  vEnd := Text + Len;
  while vCur < vEnd do
  begin
    if (aLen >= aCapacity) or not DoNextChar(vCur, vEnd, vChar) then
      Exit;
    aDest[aLen] := vChar;
    Inc(aLen);
  end;
  Result := True;
end;

function TsgcTraderJSONScanRange.ToString: string;
var
  vLen: Integer;
begin
  if not Escaped then
  begin
    SetString(Result, Text, Len);
    Exit;
  end;
  // ... the unescaped text is never longer than the raw text
  SetLength(Result, Len);
  if (Len = 0) or not Unescape(PChar(Result), Len, vLen) then
    vLen := 0;
  SetLength(Result, vLen);
end;

function TsgcTraderJSONScanRange.TryToInt64(out aValue: Int64): Boolean;
var
  vBuffer: array [0 .. CS_PLAIN_MAX - 1] of Char;
  vLen: Integer;
begin
  if not Escaped then
    Result := sgcTraderJSONScanToInt64(Text, Len, aValue)
  else
  begin
    aValue := 0;
    Result := Unescape(@vBuffer[0], CS_PLAIN_MAX, vLen) and
      sgcTraderJSONScanToInt64(@vBuffer[0], vLen, aValue);
  end;
end;

function TsgcTraderJSONScanRange.TryToTicks(const aGrid: TsgcTraderJSONScanGrid;
  out aValue: Int64): Boolean;
var
  vBuffer: array [0 .. CS_PLAIN_MAX - 1] of Char;
  vLen: Integer;
begin
  if not Escaped then
    Result := sgcTraderJSONScanToTicks(Text, Len, aGrid, aValue)
  else
  begin
    aValue := 0;
    Result := Unescape(@vBuffer[0], CS_PLAIN_MAX, vLen) and
      sgcTraderJSONScanToTicks(@vBuffer[0], vLen, aGrid, aValue);
  end;
end;

function TsgcTraderJSONScanRange.TryToDecimal
  (out aValue: TsgcTraderDecimal): Boolean;
var
  vBuffer: array [0 .. CS_PLAIN_MAX - 1] of Char;
  vLen: Integer;
begin
  if not Escaped then
    Result := sgcTraderJSONScanToDecimal(Text, Len, aValue)
  else
  begin
    aValue := TsgcTraderDecimal.Zero;
    Result := Unescape(@vBuffer[0], CS_PLAIN_MAX, vLen) and
      sgcTraderJSONScanToDecimal(@vBuffer[0], vLen, aValue);
  end;
end;

function TsgcTraderJSONScanRange.TryToDouble(out aValue: Double): Boolean;
var
  vBuffer: array [0 .. CS_PLAIN_MAX - 1] of Char;
  vLen: Integer;
begin
  if not Escaped then
    Result := sgcTraderJSONScanToDouble(Text, Len, aValue)
  else
  begin
    aValue := 0;
    Result := Unescape(@vBuffer[0], CS_PLAIN_MAX, vLen) and
      sgcTraderJSONScanToDouble(@vBuffer[0], vLen, aValue);
  end;
end;

{ TsgcTraderJSONScan }

procedure TsgcTraderJSONScan.Init(aText: PChar; aLen: Integer);
begin
  if (aText = nil) or (aLen <= 0) then
  begin
    FCur := nil;
    FEnd := nil;
  end
  else
  begin
    FCur := aText;
    FEnd := aText + aLen;
  end;
end;

procedure TsgcTraderJSONScan.Init(const aText: string);
begin
  Init(PChar(aText), Length(aText));
end;

procedure TsgcTraderJSONScan.SkipSpaces;
begin
  while (FCur < FEnd) and ((FCur^ = ' ') or (FCur^ = #9) or (FCur^ = #10) or
    (FCur^ = #13)) do
    Inc(FCur);
end;

function TsgcTraderJSONScan.MatchLiteral(const aLiteral: string): Boolean;
var
  vLen: Integer;
begin
  vLen := Length(aLiteral);
  Result := (FEnd - FCur >= vLen) and CompareMem(FCur, Pointer(aLiteral),
    vLen * SizeOf(Char));
  if Result then
    Inc(FCur, vLen);
end;

function TsgcTraderJSONScan.ScanString(out aValue
  : TsgcTraderJSONScanRange): Boolean;
var
  vCur, vStart: PChar;
  vCode: Integer;
  vEscaped: Boolean;
begin
  Result := False;
  aValue.Text := nil;
  aValue.Len := 0;
  aValue.Escaped := False;
  if (FCur >= FEnd) or (FCur^ <> '"') then
    Exit;
  vStart := FCur + 1;
  vCur := vStart;
  vEscaped := False;
  while vCur < FEnd do
  begin
    case vCur^ of
      '"':
        begin
          aValue.Text := vStart;
          aValue.Len := vCur - vStart;
          aValue.Escaped := vEscaped;
          FCur := vCur + 1;
          Result := True;
          Exit;
        end;
      #0 .. #31:
        Exit;
      '\':
        begin
          vEscaped := True;
          Inc(vCur);
          if vCur >= FEnd then
            Exit;
          case vCur^ of
            '"', '\', '/', 'b', 'f', 'n', 'r', 't':
              ;
            'u':
              begin
                if (FEnd - vCur < 5) or not DoHex4(vCur + 1, vCode) then
                  Exit;
                Inc(vCur, 4);
              end;
          else
            Exit;
          end;
        end;
    end;
    Inc(vCur);
  end;
end;

function TsgcTraderJSONScan.ScanNumber(out aValue
  : TsgcTraderJSONScanRange): Boolean;
var
  vCur: PChar;
begin
  Result := False;
  aValue.Text := FCur;
  aValue.Len := 0;
  aValue.Escaped := False;
  vCur := FCur;
  if (vCur < FEnd) and (vCur^ = '-') then
    Inc(vCur);
  if vCur >= FEnd then
    Exit;
  if vCur^ = '0' then
    Inc(vCur)
  else if (vCur^ >= '1') and (vCur^ <= '9') then
  begin
    while (vCur < FEnd) and (vCur^ >= '0') and (vCur^ <= '9') do
      Inc(vCur);
  end
  else
    Exit;
  if (vCur < FEnd) and (vCur^ = '.') then
  begin
    Inc(vCur);
    if (vCur >= FEnd) or (vCur^ < '0') or (vCur^ > '9') then
      Exit;
    while (vCur < FEnd) and (vCur^ >= '0') and (vCur^ <= '9') do
      Inc(vCur);
  end;
  if (vCur < FEnd) and ((vCur^ = 'e') or (vCur^ = 'E')) then
  begin
    Inc(vCur);
    if (vCur < FEnd) and ((vCur^ = '+') or (vCur^ = '-')) then
      Inc(vCur);
    if (vCur >= FEnd) or (vCur^ < '0') or (vCur^ > '9') then
      Exit;
    while (vCur < FEnd) and (vCur^ >= '0') and (vCur^ <= '9') do
      Inc(vCur);
  end;
  aValue.Len := vCur - FCur;
  FCur := vCur;
  Result := True;
end;

function TsgcTraderJSONScan.BeginObject: Boolean;
begin
  SkipSpaces;
  Result := (FCur < FEnd) and (FCur^ = '{');
  if Result then
    Inc(FCur);
end;

function TsgcTraderJSONScan.BeginArray: Boolean;
begin
  SkipSpaces;
  Result := (FCur < FEnd) and (FCur^ = '[');
  if Result then
    Inc(FCur);
end;

function TsgcTraderJSONScan.NextMember(var aFirst: Boolean;
  out aKey: TsgcTraderJSONScanRange): TsgcTraderJSONScanStep;
var
  vLen: Integer;
begin
  Result := jssError;
  aKey.Text := nil;
  aKey.Len := 0;
  aKey.Escaped := False;
  SkipSpaces;
  if FCur >= FEnd then
    Exit;
  // ... "}" closes an empty object or follows a member, never a comma
  if FCur^ = '}' then
  begin
    Inc(FCur);
    Result := jssEnd;
    Exit;
  end;
  if not aFirst then
  begin
    if FCur^ <> ',' then
      Exit;
    Inc(FCur);
    SkipSpaces;
  end;
  if not ScanString(aKey) then
    Exit;
  // ... an escaped key that fits is decoded, so Len and Text[i] are exact
  if aKey.Escaped and aKey.Unescape(@FKey[0], CS_SGC_TRADER_JSONSCAN_KEY_MAX,
    vLen) then
  begin
    aKey.Text := @FKey[0];
    aKey.Len := vLen;
    aKey.Escaped := False;
  end;
  SkipSpaces;
  if (FCur >= FEnd) or (FCur^ <> ':') then
    Exit;
  Inc(FCur);
  aFirst := False;
  Result := jssItem;
end;

function TsgcTraderJSONScan.NextElement(var aFirst: Boolean)
  : TsgcTraderJSONScanStep;
begin
  Result := jssError;
  SkipSpaces;
  if FCur >= FEnd then
    Exit;
  if FCur^ = ']' then
  begin
    Inc(FCur);
    Result := jssEnd;
    Exit;
  end;
  if not aFirst then
  begin
    if FCur^ <> ',' then
      Exit;
    Inc(FCur);
    SkipSpaces;
    if (FCur >= FEnd) or (FCur^ = ']') then
      Exit;
  end;
  aFirst := False;
  Result := jssItem;
end;

function TsgcTraderJSONScan.ReadString(out aValue
  : TsgcTraderJSONScanRange): Boolean;
begin
  SkipSpaces;
  Result := ScanString(aValue);
end;

function TsgcTraderJSONScan.ReadNumber(out aValue
  : TsgcTraderJSONScanRange): Boolean;
begin
  SkipSpaces;
  Result := ScanNumber(aValue);
end;

function TsgcTraderJSONScan.ReadText(out aValue
  : TsgcTraderJSONScanRange): Boolean;
begin
  SkipSpaces;
  if (FCur < FEnd) and (FCur^ = '"') then
    Result := ScanString(aValue)
  else
    Result := ScanNumber(aValue);
end;

function TsgcTraderJSONScan.ReadInt64(out aValue: Int64): Boolean;
var
  vRange: TsgcTraderJSONScanRange;
begin
  aValue := 0;
  Result := ReadText(vRange) and vRange.TryToInt64(aValue);
end;

function TsgcTraderJSONScan.ReadBoolean(out aValue: Boolean): Boolean;
begin
  Result := False;
  aValue := False;
  SkipSpaces;
  if FCur >= FEnd then
    Exit;
  if FCur^ = 't' then
  begin
    Result := MatchLiteral('true');
    aValue := Result;
  end
  else if FCur^ = 'f' then
    Result := MatchLiteral('false');
end;

function TsgcTraderJSONScan.SkipValueDepth(aDepth: Integer): Boolean;
var
  vFirst: Boolean;
  vKey: TsgcTraderJSONScanRange;
begin
  Result := False;
  SkipSpaces;
  if FCur >= FEnd then
    Exit;
  case FCur^ of
    '"':
      Result := ScanString(vKey);
    '-', '0' .. '9':
      Result := ScanNumber(vKey);
    't':
      Result := MatchLiteral('true');
    'f':
      Result := MatchLiteral('false');
    'n':
      Result := MatchLiteral('null');
    '{':
      begin
        if aDepth >= CS_SGC_TRADER_JSONSCAN_MAX_DEPTH then
          Exit;
        Inc(FCur);
        vFirst := True;
        repeat
          case NextMember(vFirst, vKey) of
            jssError:
              Exit;
            jssEnd:
              Break;
          end;
          if not SkipValueDepth(aDepth + 1) then
            Exit;
        until False;
        Result := True;
      end;
    '[':
      begin
        if aDepth >= CS_SGC_TRADER_JSONSCAN_MAX_DEPTH then
          Exit;
        Inc(FCur);
        vFirst := True;
        repeat
          case NextElement(vFirst) of
            jssError:
              Exit;
            jssEnd:
              Break;
          end;
          if not SkipValueDepth(aDepth + 1) then
            Exit;
        until False;
        Result := True;
      end;
  end;
end;

function TsgcTraderJSONScan.SkipValue: Boolean;
begin
  Result := SkipValueDepth(1);
end;

function TsgcTraderJSONScan.Finish: Boolean;
begin
  // ... only whitespace may follow the root value
  SkipSpaces;
  Result := FCur >= FEnd;
end;

end.
