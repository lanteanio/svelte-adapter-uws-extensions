// Locate the members of a serialized JSON container. Keep values as text,
// including lone surrogate escapes, and skip nested values iteratively.
// Retained rows may include JSON whitespace and escaped property names.
export const JSON_PARTS = String.raw`
local function skipWs(s, pos)
  return string.find(s, '[^ \t\r\n]', pos)
end
local function stringEnd(s, pos)
  while true do
    pos = string.find(s, '["\\]', pos + 1)
    if not pos then return nil end
    if string.byte(s, pos) == 34 then return pos end
    pos = pos + 1
  end
end
local function valueEnd(s, pos)
  local c = string.byte(s, pos)
  if c == 34 then return stringEnd(s, pos) end
  if c ~= 123 and c ~= 91 then
    local last = string.find(s, '[%s,}%]]', pos)
    if last and last > pos then return last - 1 end
    return nil
  end
  local depth = 1
  repeat
    pos = string.find(s, '["{}%[%]]', pos + 1)
    if not pos then return nil end
    c = string.byte(s, pos)
    if c == 34 then
      pos = stringEnd(s, pos)
      if not pos then return nil end
    elseif c == 123 or c == 91 then depth = depth + 1
    else depth = depth - 1 end
  until depth == 0
  return pos
end
-- Compare names by their JSON string value. Decode valid surrogate pairs
-- together and keep lone units as escapes. A literal backslash must stay
-- distinct from the beginning of a Unicode escape in the following text.
local function normalizeEscape(escape)
  local ok, text = pcall(cjson.decode, '"' .. escape .. '"')
  if not ok then return string.lower(escape) end
  if text == '/' or string.byte(text) == 127 then return text end
  return string.sub(cjson.encode(text), 2, -2)
end
local function jsonString(raw)
  if not string.find(raw, '\\', 1, true) then return raw end
  raw = string.gsub(raw, '\\\\', '\\u005c')
  raw = string.gsub(raw, '\\/', '/')
  raw = string.gsub(raw, '\\u[dD][89aAbB]%x%x\\u[dD][c-fC-F]%x%x', normalizeEscape)
  return (string.gsub(raw, '\\u%x%x%x%x', normalizeEscape))
end
local function jsonParts(s)
  local pos = skipWs(s, 1)
  if not pos then return nil end
  local object = string.byte(s, pos) == 123
  if not object and string.byte(s, pos) ~= 91 then return nil end
  local parts, close = {}, object and 125 or 93
  pos = skipWs(s, pos + 1)
  if not pos then return nil end
  while string.byte(s, pos) ~= close do
    local key
    if object then
      if string.byte(s, pos) ~= 34 then return nil end
      local last = stringEnd(s, pos)
      local colon = last and skipWs(s, last + 1)
      if not colon or string.byte(s, colon) ~= 58 then return nil end
      key = jsonString(string.sub(s, pos, last))
      pos = skipWs(s, colon + 1)
      if not pos then return nil end
    else key = #parts + 1 end
    local last = valueEnd(s, pos)
    if not last then return nil end
    parts[key] = string.sub(s, pos, last)
    pos = skipWs(s, last + 1)
    if not pos then return nil end
    if string.byte(s, pos) == close then break end
    if string.byte(s, pos) ~= 44 then return nil end
    pos = skipWs(s, pos + 1)
    if not pos or string.byte(s, pos) == close then return nil end
  end
  if skipWs(s, pos + 1) then return nil end
  return parts, object
end
`;
export const JSON_VALIDATION = String.raw`
local JSON_NULL = {}
local JSON_MAX_DEPTH = 1000
local function isHex(b)
  return b and ((b >= 48 and b <= 57) or (b >= 65 and b <= 70) or (b >= 97 and b <= 102))
end
local function strictStringEnd(s, pos)
  while true do
    local p = string.find(s, '[%c"\\]', pos + 1)
    if not p then return nil end
    local b = string.byte(s, p)
    if b == 34 then return p end
    if b == 92 then
      local esc = string.byte(s, p + 1)
      if esc == 34 or esc == 92 or esc == 47 or esc == 98 or esc == 102 or esc == 110 or esc == 114 or esc == 116 then
        pos = p + 1
      elseif esc == 117 then
        if not (isHex(string.byte(s, p + 2)) and isHex(string.byte(s, p + 3))
          and isHex(string.byte(s, p + 4)) and isHex(string.byte(s, p + 5))) then return nil end
        pos = p + 5
      else
        return nil
      end
    elseif b < 32 then
      return nil
    else
      pos = p
    end
  end
end
local function strictScalarEnd(s, pos, decodeValue)
  local c = string.byte(s, pos)
  if c == 116 then
    if string.sub(s, pos, pos + 3) == 'true' then return pos + 3, true end
    return nil
  elseif c == 102 then
    if string.sub(s, pos, pos + 4) == 'false' then return pos + 4, false end
    return nil
  elseif c == 110 then
    if string.sub(s, pos, pos + 3) == 'null' then return pos + 3, JSON_NULL end
    return nil
  elseif c == 45 or (c and c >= 48 and c <= 57) then
    local p = pos
    if c == 45 then
      p = p + 1
      c = string.byte(s, p)
    end
    if not c or c < 48 or c > 57 then return nil end
    if c == 48 then
      p = p + 1
    else
      repeat
        p = p + 1
        c = string.byte(s, p)
      until not c or c < 48 or c > 57
    end
    if string.byte(s, p) == 46 then
      p = p + 1
      c = string.byte(s, p)
      if not c or c < 48 or c > 57 then return nil end
      repeat
        p = p + 1
        c = string.byte(s, p)
      until not c or c < 48 or c > 57
    end
    local exp = string.byte(s, p)
    if exp == 101 or exp == 69 then
      p = p + 1
      local sign = string.byte(s, p)
      if sign == 43 or sign == 45 then p = p + 1 end
      c = string.byte(s, p)
      if not c or c < 48 or c > 57 then return nil end
      repeat
        p = p + 1
        c = string.byte(s, p)
      until not c or c < 48 or c > 57
    end
    if decodeValue then return p - 1, tonumber(string.sub(s, pos, p - 1)) end
    return p - 1
  end
  return nil
end
-- Single-pass iterative validator for a complete JSON object. Accepts lone
-- UTF-16 surrogate escapes so presence data preserves cut emoji strings.
local function validJsonObject(s, maxDepth)
  if type(s) ~= 'string' then return nil end
  maxDepth = maxDepth or JSON_MAX_DEPTH
  local start = skipWs(s, 1)
  if not start or string.byte(s, start) ~= 123 then return nil end
  local pos = skipWs(s, start + 1)
  if not pos then return nil end
  if string.byte(s, pos) == 125 then
    if skipWs(s, pos + 1) then return nil end
    return start, pos
  end
  local stack
  local close = 125
  local depth = 1
  while true do
    if close == 125 then
      if string.byte(s, pos) ~= 34 then return nil end
      local last = strictStringEnd(s, pos)
      if not last then return nil end
      local colon = skipWs(s, last + 1)
      if not colon or string.byte(s, colon) ~= 58 then return nil end
      pos = skipWs(s, colon + 1)
      if not pos then return nil end
    end
    local c = string.byte(s, pos)
    local descend = false
    local emptyNested = false
    if c == 123 or c == 91 then
      depth = depth + 1
      if depth > maxDepth then return nil end
      if not stack then stack = {close} end
      close = (c == 123) and 125 or 93
      stack[depth] = close
      pos = skipWs(s, pos + 1)
      if not pos then return nil end
      if string.byte(s, pos) == close then
        emptyNested = true
      else
        descend = true
      end
    elseif c == 34 then
      pos = strictStringEnd(s, pos)
      if not pos then return nil end
    else
      pos = strictScalarEnd(s, pos, false)
      if not pos then return nil end
    end
    if not descend then
      while true do
        if emptyNested then
          emptyNested = false
          depth = depth - 1
          close = stack[depth]
        else
          pos = skipWs(s, pos + 1)
          if not pos then return nil end
          local sep = string.byte(s, pos)
          if sep == close then
            depth = depth - 1
            if depth == 0 then
              if skipWs(s, pos + 1) then return nil end
              return start, pos
            end
            close = stack[depth]
          elseif sep == 44 then
            pos = skipWs(s, pos + 1)
            if not pos or string.byte(s, pos) == close then return nil end
            break
          else
            return nil
          end
        end
      end
    end
  end
end
`;
const JSON_IDENTITY = String.raw`
local JSON_OBJ, JSON_ARR = {}, {}
local JSON_MAX_NODES = 100000
-- Single-pass iterative JSON parser for bounded identity comparison.
-- Never rescans nested subtrees and distinguishes empty arrays from objects.
local function parseJson(s, maxDepth, maxNodes)
  if type(s) ~= 'string' then return nil end
  maxDepth = maxDepth or JSON_MAX_DEPTH
  maxNodes = maxNodes or JSON_MAX_NODES
  local pos = skipWs(s, 1)
  if not pos then return nil end
  local c = string.byte(s, pos)
  if c == 34 then
    local last = strictStringEnd(s, pos)
    if not last or skipWs(s, last + 1) then return nil end
    return string.sub(s, pos, last)
  elseif c ~= 123 and c ~= 91 then
    local last, val = strictScalarEnd(s, pos, true)
    if not last or skipWs(s, last + 1) then return nil end
    return val
  end
  local root = (c == 123) and {[JSON_OBJ] = true} or {[JSON_ARR] = true}
  local closeStack = {(c == 123) and 125 or 93}
  local nodeStack = {root}
  local lenStack = {0}
  local depth, nodes = 1, 1
  pos = skipWs(s, pos + 1)
  if not pos then return nil end
  if string.byte(s, pos) == closeStack[1] then
    if skipWs(s, pos + 1) then return nil end
    return root
  end
  while true do
    local container = nodeStack[depth]
    local close = closeStack[depth]
    local key
    if close == 125 then
      if string.byte(s, pos) ~= 34 then return nil end
      local last = strictStringEnd(s, pos)
      if not last then return nil end
      key = jsonString(string.sub(s, pos, last))
      local colon = skipWs(s, last + 1)
      if not colon or string.byte(s, colon) ~= 58 then return nil end
      pos = skipWs(s, colon + 1)
      if not pos then return nil end
    else
      key = lenStack[depth] + 1
      lenStack[depth] = key
    end
    nodes = nodes + 1
    if nodes > maxNodes then return nil end
    c = string.byte(s, pos)
    local descend = false
    local emptyNested = false
    if c == 123 or c == 91 then
      depth = depth + 1
      if depth > maxDepth then return nil end
      local childClose = (c == 123) and 125 or 93
      local child = (c == 123) and {[JSON_OBJ] = true} or {[JSON_ARR] = true}
      container[key] = child
      closeStack[depth] = childClose
      nodeStack[depth] = child
      lenStack[depth] = 0
      pos = skipWs(s, pos + 1)
      if not pos then return nil end
      if string.byte(s, pos) == childClose then
        emptyNested = true
      else
        descend = true
      end
    elseif c == 34 then
      local last = strictStringEnd(s, pos)
      if not last then return nil end
      container[key] = string.sub(s, pos, last)
      pos = last
    else
      local last, val = strictScalarEnd(s, pos, true)
      if not last then return nil end
      container[key] = val
      pos = last
    end
    if not descend then
      while true do
        if emptyNested then
          emptyNested = false
          depth = depth - 1
        else
          pos = skipWs(s, pos + 1)
          if not pos then return nil end
          local sep = string.byte(s, pos)
          if sep == closeStack[depth] then
            depth = depth - 1
            if depth == 0 then
              if skipWs(s, pos + 1) then return nil end
              return root
            end
          elseif sep == 44 then
            pos = skipWs(s, pos + 1)
            if not pos or string.byte(s, pos) == closeStack[depth] then return nil end
            break
          else
            return nil
          end
        end
      end
    end
  end
end
`;
export const JSON_STRICT = JSON_VALIDATION + JSON_IDENTITY;
