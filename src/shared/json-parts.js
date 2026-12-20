// Locate the members of a serialized JSON container. Keep values as text,
// including lone surrogate escapes, and skip nested values iteratively.
// Retained rows may include JSON whitespace and escaped property names.
export const JSON_PARTS = String.raw`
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
  if text == '/' then return text end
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
  local pos = string.find(s, '%S')
  if not pos then return nil end
  local object = string.byte(s, pos) == 123
  if not object and string.byte(s, pos) ~= 91 then return nil end
  local parts, close = {}, object and 125 or 93
  pos = string.find(s, '%S', pos + 1)
  if not pos then return nil end
  while string.byte(s, pos) ~= close do
    local key
    if object then
      if string.byte(s, pos) ~= 34 then return nil end
      local last = stringEnd(s, pos)
      local colon = last and string.find(s, '%S', last + 1)
      if not colon or string.byte(s, colon) ~= 58 then return nil end
      key = jsonString(string.sub(s, pos, last))
      pos = string.find(s, '%S', colon + 1)
      if not pos then return nil end
    else key = #parts + 1 end
    local last = valueEnd(s, pos)
    if not last then return nil end
    parts[key] = string.sub(s, pos, last)
    pos = string.find(s, '%S', last + 1)
    if not pos then return nil end
    if string.byte(s, pos) == close then break end
    if string.byte(s, pos) ~= 44 then return nil end
    pos = string.find(s, '%S', pos + 1)
    if not pos or string.byte(s, pos) == close then return nil end
  end
  if string.find(s, '%S', pos + 1) then return nil end
  return parts, object
end
`;
