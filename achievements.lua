local RatedStats, Achiev = ...
local playerName   = UnitName("player") .. "-" .. GetRealmName()
local lastMatchActive = 0
local hasAnnouncedCurrentMatch = false
local pendingArenaSummary = false
local pendingArenaBracket = nil

local f = CreateFrame("Frame")
f:RegisterEvent("ADDON_LOADED")
f:SetScript("OnEvent", function(self, event, addonName)
    if addonName ~= "RatedStats" then return end

    -- now it's safe to grab the namespace
    local RSTATS = _G.RSTATS

    if RSTATS then
        RSTATS:RegisterModule("Achiev", "Achievement Tooltip Enhancements", true)
    end

    -- we don't need this frame any more
    self:UnregisterEvent("ADDON_LOADED")
end)

-- Determine the region and use the appropriate achievement data
local regionMap = {
    [1] = "US",
    [2] = "KR",
    [3] = "EU",
    [4] = "TW",
}

local regionID = GetCurrentRegion()
local regionCode = regionMap[regionID] or "US"

-- Normalize realm display names (Twilight's Hammer, Pozzo dell'Eternità, etc.)
-- to the slug format used by the Blizzard API / our region files:
--  - lowercase
--  - spaces -> '-'
--  - apostrophes removed
--  - common accents stripped
-- Normalize names/realms to the key format used by the Blizzard API / region files.
local CyrillicLowerMap = {
    ["А"]="а", ["Б"]="б", ["В"]="в", ["Г"]="г", ["Д"]="д", ["Е"]="е", ["Ё"]="ё",
    ["Ж"]="ж", ["З"]="з", ["И"]="и", ["Й"]="й", ["К"]="к", ["Л"]="л", ["М"]="м",
    ["Н"]="н", ["О"]="о", ["П"]="п", ["Р"]="р", ["С"]="с", ["Т"]="т", ["У"]="у",
    ["Ф"]="ф", ["Х"]="х", ["Ц"]="ц", ["Ч"]="ч", ["Ш"]="ш", ["Щ"]="щ", ["Ъ"]="ъ",
    ["Ы"]="ы", ["Ь"]="ь", ["Э"]="э", ["Ю"]="ю", ["Я"]="я",
    ["І"]="і", ["Ї"]="ї", ["Є"]="є", ["Ґ"]="ґ",
}

local RealmSlugOverrides = {
    -- KR
    ["아즈샤라"] = "azshara",
    ["하이잘"] = "hyjal",
    ["데스윙"] = "deathwing",
    ["헬스크림"] = "hellscream",
    ["줄진"] = "zuljin",
    ["세나리우스"] = "cenarius",
    ["불타는-군단"] = "burning-legion",
    ["불타는군단"] = "burning-legion",
    ["듀로탄"] = "durotan",
    ["가로나"] = "garona",
    ["윈드러너"] = "windrunner",
    ["굴단"] = "guldan",
    ["달라란"] = "dalaran",
    ["노르간논"] = "norgannon",
    ["말퓨리온"] = "malfurion",
    ["알렉스트라자"] = "alexstrasza",
    ["스톰레이지"] = "stormrage",
    ["렉사르"] = "rexxar",
    ["와일드해머"] = "wildhammer",

    -- TW
    ["暗影之月"] = "shadowmoon",
    ["日落沼澤"] = "sundown-marsh",
    ["阿薩斯"] = "arthas",
    ["水晶之刺"] = "crystalpine-stinger",
    ["世界之樹"] = "world-tree",
    ["銀翼要塞"] = "silverwing-hold",
    ["語風"] = "whisperwind",
    ["聖光之願"] = "lights-hope",
    ["血之谷"] = "bleeding-hollow",
    ["憤怒使者"] = "wrathbringer",
    ["奎爾多雷"] = "queldorei",
    ["地獄吼"] = "hellscream",
    ["尖石"] = "spirestone",
    ["天空之牆"] = "skywall",
    ["冰風崗"] = "chillwind-point",
    ["屠魔山谷"] = "demon-fall-canyon",
    ["霜鬃"] = "frostmane",
    ["狂熱之刃"] = "zealot-blade",
    ["寒冰皇冠"] = "icecrown",
    ["冰冠"] = "icecrown",
    ["龍喉"] = "dragonmaw",
    ["雷鱗"] = "stormscale",
    ["米奈希爾"] = "menethil",
    ["亞雷戈斯"] = "arygos",
    ["雲蛟衛"] = "order-of-the-cloud-serpent",
    ["克羅之刃"] = "krol-blade",
    ["老馬布蘭契"] = "old-blanchy",
}

local function NormalizeTextLower(text)
    if not text or text == "" then return text end

    text = text:lower()

    for upper, lower in pairs(CyrillicLowerMap) do
        text = text:gsub(upper, lower)
    end

    return text
end

local function NormalizeRealmSlug(realm)
    if not realm or realm == "" then
        realm = GetRealmName() or ""
    end

    -- Fix cases like "Twilight'sHammer" → "Twilight's Hammer"
    -- i.e. "'s" immediately followed by an uppercase letter.
    -- Do this *before* lowercasing so we can detect %u properly.
    realm = realm:gsub("(%l's)(%u)", "%1 %2")

    realm = NormalizeTextLower(realm)

    -- remove apostrophes and similar
    realm = realm:gsub("['’`]", "")

    realm = realm:gsub("^%s+", ""):gsub("%s+$", "")

    -- spaces become hyphens
    realm = realm:gsub("%s+", "-")

    -- strip common Latin-1 accents
    realm = realm
        :gsub("[àáâä]", "a")
        :gsub("[èéêë]", "e")
        :gsub("[ìíîï]", "i")
        :gsub("[òóôö]", "o")
        :gsub("[ùúûü]", "u")

    realm = realm:gsub("%-+", "-")
    realm = realm:gsub("^%-+", ""):gsub("%-+$", "")

    realm = RealmSlugOverrides[realm] or realm

    return realm
end

local function NormalizeCharacterKey(key, fallbackRealm)
    if not key or type(key) ~= "string" or key == "" then return nil end

    local name, realm = key:match("^([^-]+)%-(.+)$")
    if not name then
        name = key
        realm = fallbackRealm
    end

    name = NormalizeTextLower(name)
    realm = NormalizeRealmSlug(realm or GetRealmName() or "")

    if realm and realm ~= "" then
        return name .. "-" .. realm, name
    end

    return name, name
end

-- Merge monolithic or chunked achievement files into one table
local function mergeRegionParts(region)
    local merged = {}
    local baseName = "ACHIEVEMENTS_" .. region
    local base = _G[baseName]
    if type(base) == "table" then
        for _, v in ipairs(base) do
            table.insert(merged, v)
        end
    end

    local partIndex = 1
    while true do
        local part = _G[baseName .. "_PART" .. partIndex]
        if type(part) ~= "table" then break end
        for _, v in ipairs(part) do
            table.insert(merged, v)
        end
        partIndex = partIndex + 1
    end

    return merged
end

local regionData = mergeRegionParts(regionCode)

-- Cache table to avoid repeat lookups
local achievementCache = {}

-- Midnight/PTR: tooltip unit tokens can be "secret" values; never pass them to UnitIsPlayer().
local function SafeUnitIsPlayer(unit)
    if not unit or type(unit) ~= "string" then return false end
    if issecretvalue and issecretvalue(unit) then return false end
    local ok, res = pcall(UnitIsPlayer, unit)
    return ok and res
end

-- 🔹 Build fast lookup index for character → entry
local regionLookup = {}
local regionLookupByName = {}

local function AddRegionLookupKey(key, entry)
    local fullKey, baseName = NormalizeCharacterKey(key)
    if not fullKey then return end

    regionLookup[fullKey] = entry

    if baseName and baseName ~= "" then
        local existing = regionLookupByName[baseName]
        if existing == nil then
            regionLookupByName[baseName] = entry
        elseif existing ~= entry then
            regionLookupByName[baseName] = false
        end
    end
end

local function LookupRegionEntry(key)
    local fullKey, baseName = NormalizeCharacterKey(key)
    if not fullKey then return nil, nil end

    local entry = regionLookup[fullKey]
    if entry then
        return entry, fullKey
    end

    local nameEntry = baseName and regionLookupByName[baseName]
    if nameEntry then
        return nameEntry, fullKey
    end

    return nil, fullKey
end

for _, entry in ipairs(regionData) do
    -- main character key
    if entry.character then
        AddRegionLookupKey(entry.character, entry)
    end
    -- alt keys: point each alt at the same entry as the main
    if entry.alts and type(entry.alts) == "table" then
        for _, altName in ipairs(entry.alts) do
            if type(altName) == "string" and altName ~= "" then
                AddRegionLookupKey(altName, entry)
            end
        end
    end
end

local R1Titles = {
    "Primal Gladiator", "Wild Gladiator", "Warmongering Gladiator",
    "Vindictive Gladiator", "Fearless Gladiator", "Cruel Gladiator",
    "Ferocious Gladiator", "Fierce Gladiator", "Demonic Gladiator",
    "Dread Gladiator", "Sinister Gladiator", "Notorious Gladiator",
    "Corrupted Gladiator", "Sinful Gladiator", "Unchained Gladiator",
    "Cosmic Gladiator", "Eternal Gladiator", "Crimson Gladiator",
    "Obsidian Gladiator", "Draconic Gladiator", "Seasoned Gladiator",
    "Forged Warlord", "Forged Marshal", "Forged Legend", "Forged Gladiator",
    "Prized Warlord", "Prized Marshal", "Prized Legend", "Prized Gladiator",
    "Astral Warlord", "Astral Marshal", "Astral Legend", "Astral Gladiator",
    "Galactic Warlord", "Galactic Marshal", "Galactic Legend", "Galactic Gladiator",
    "Venomous Warlord", "Venomous Marshal", "Venomous Legend", "Venomous Gladiator"
}

local HeroTitles = {
    "Hero of the Horde",
    "Hero of the Alliance"
}

local PvpRankColumns = {
    { key = "a",  label = "Combat (1400)",         prefix = "Combatant I:",   icon = "Interface\\PVPFrame\\Icons\\UI_RankedPvP_02_Small.blp" },
    { key = "b",  label = "Combat (1500)",         prefix = "Combatant II:",  icon = "Interface\\PVPFrame\\Icons\\UI_RankedPvP_02_Small.blp" },
    { key = "c",  label = "Chall (1600)",          prefix = "Challenger I:",  icon = "Interface\\PVPFrame\\Icons\\UI_RankedPvP_03_Small.blp" },
    { key = "d",  label = "Chall (1700)",          prefix = "Challenger II:", icon = "Interface\\PVPFrame\\Icons\\UI_RankedPvP_03_Small.blp" },
    { key = "e",  label = "Rival (1800)",          prefix = "Rival I:",       icon = "Interface\\PVPFrame\\Icons\\UI_RankedPvP_04_Small.blp" },
    { key = "f",  label = "Rival (1950)",          prefix = "Rival II:",      icon = "Interface\\PVPFrame\\Icons\\UI_RankedPvP_04_Small.blp" },
    { key = "g",  label = "Duelist (2100)",        prefix = "Duelist:",       icon = "Interface\\PVPFrame\\Icons\\UI_RankedPvP_05_Small.blp" },
    { key = "h1", label = "General (2200)",        prefix = "General",        icon = "Interface\\PvPRankBadges\\PvPRank12.blp", hidden = true },
    { key = "h2", label = "Marshal (2200)",        prefix = "Marshal",        icon = "Interface\\PvPRankBadges\\PvPRank12.blp", hidden = true },
    { key = "h3", label = "Warlord (2300)",        prefix = "Warlord",        icon = "Interface\\PvPRankBadges\\PvPRank13.blp", hidden = true },
    { key = "h4", label = "Field Marshal (2300)",  prefix = "Field Marshal",  icon = "Interface\\PvPRankBadges\\PvPRank13.blp", hidden = true },
    { key = "h5", label = "High Warlord (2400)",   prefix = "High Warlord",   icon = "Interface\\PvPRankBadges\\PvPRank14.blp", hidden = true },
    { key = "h6", label = "Grand Marshal (2400)",  prefix = "Grand Marshal",  icon = "Interface\\PvPRankBadges\\PvPRank14.blp", hidden = true },
    { key = "i",  label = "Elite (2400)",          prefix = "Elite:",         icon = "Interface\\PVPFrame\\Icons\\UI_RankedPvP_06_Small.blp" },
    { key = "j",  label = "Strategist (2400)",     prefix = "Strategist:",    icon = "Interface\\PVPFrame\\Icons\\UI_RankedPvP_07_Small.blp", tint = { 0.20, 1.00, 0.20 } }, -- brighter green
    { key = "k",  label = "Glad (2400)",           prefix = "Gladiator:",     icon = "Interface\\PVPFrame\\Icons\\UI_RankedPvP_07_Small.blp", tint = { 1.00, 0.35, 0.95 } }, -- brighter pink
    { key = "l",  label = "Legend (2400)",         prefix = "Legend:",        icon = "Interface\\PVPFrame\\Icons\\UI_RankedPvP_07_Small.blp", tint = { 1.00, 0.35, 0.20 } }, -- brighter red
    { key = "m1", label = "Three's Company (2700)",prefix = "Three's Company",icon = "Interface\\Icons\\Achievement_Arena_3v3_7", hidden = true },
    { key = "n",  label = "Rank 1 (0.1%)",         r1 = true,                 icon = "Interface\\PVPFrame\\Icons\\UI_RankedPvP_07_Small.blp" },
    { key = "o",  label = "Hero (0.5%)",           hero = true,               icons = {
        "Interface\\PvPRankBadges\\PvPRankHorde.blp",
        "Interface\\PvPRankBadges\\PvPRankAlliance.blp"
    }},
}

-- Center text in fixed-width column
local function centerText(text, width)
    local str = tostring(text)
    local len = #str
    local pad = math.max(0, math.floor((width - len) / 2))
    return string.rep(" ", pad) .. str .. string.rep(" ", width - len - pad)
end

local function GetPvpAchievementSummary(entry)
    local summary = {}
    local highestRank = nil
    local highestRankIndex = 0
    local highestPrefix = nil
    local highestLabel  = nil

    for _, col in ipairs(PvpRankColumns) do
        summary[col.key] = 0
    end

    -- Region exports union every alt cluster by achievement ID. Count each
    -- distinct ID once so alts (or repeated generated fields) cannot inflate
    -- a season's title total.
    local seenAchievementIds = {}
    local seenHeroSeasons = {}
    for key, val in pairs(entry) do
        local index = type(key) == "string" and key:match("^name(%d+)$")
        local achievementId = index and entry["id" .. index]
        if type(achievementId) == "number" and not seenAchievementIds[achievementId] and type(val) == "string" then
            seenAchievementIds[achievementId] = true
            local name = val:lower()

            for i, col in ipairs(PvpRankColumns) do
                if col.prefix and name:find(col.prefix:lower(), 1, true) then
                    summary[col.key] = summary[col.key] + 1
                    if i > highestRankIndex then
                        highestRank = val  -- ✅ store actual match string
                        highestRankIndex = i
                        highestPrefix = col.prefix
                        highestLabel  = col.label
                    end
                elseif col.r1 then
                    for _, r1 in ipairs(R1Titles) do
                        local r1Name = r1:lower()
                        if name == r1Name or name:find(r1Name .. ":", 1, true) == 1 then
                            summary[col.key] = summary[col.key] + 1
                            if i > highestRankIndex then
                                highestRank = r1
                                highestRankIndex = i
                                highestPrefix = "Rank 1"
                                highestLabel  = col.label
                            end
                        end
                    end
                elseif col.hero then
                    for _, hero in ipairs(HeroTitles) do
                        local heroName = hero:lower()
                        local season = name:match("^" .. heroName .. ":%s*(.+)$")
                        if name == heroName or season then
                            -- Faction counterparts have different IDs. The
                            -- generic title unlock is not another season.
                            if season and not seenHeroSeasons[season] then
                                seenHeroSeasons[season] = true
                                summary[col.key] = summary[col.key] + 1
                            end
                            if i > highestRankIndex then
                                highestRank = hero
                                highestRankIndex = i
                                highestPrefix = "Hero"
                                highestLabel  = col.label
                            end
                        end
                    end
                end
            end
        end
    end

    return { summary = summary, highest = highestRank, prefix = highestPrefix, label = highestLabel }
end

-- Build a |T...|t tag, optionally tinted via vertex color.
-- UI_RankedPvP_0X_Small icons are 64x64, so we can use full coords safely. :contentReference[oaicite:3]{index=3}
local function MakeIconTag(texturePath, size, offsetY, tint)
    offsetY = offsetY or 0
    if tint and type(tint) == "table" then
        local r = math.floor(((tint[1] or 1) * 255) + 0.5)
        local g = math.floor(((tint[2] or 1) * 255) + 0.5)
        local b = math.floor(((tint[3] or 1) * 255) + 0.5)

        -- |T texture:height:width:offsetX:offsetY:textureW:textureH:left:right:top:bottom:r:g:b |t :contentReference[oaicite:4]{index=4}
        return string.format("|T%s:%d:%d:0:%d:64:64:0:64:0:64:%d:%d:%d|t",
            texturePath, size, size, offsetY, r, g, b)
    end

    return string.format("|T%s:%d:%d:0:%d|t", texturePath, size, size, offsetY)
end

-- Icons and counts share pixel-sized columns; spaces in a proportional font
-- cannot keep separate rows aligned, especially when counts gain a digit.
local function IsReadableTooltipNumber(value)
    return not (issecretvalue and issecretvalue(value)) and type(value) == "number"
end

local function PrepareAchievementColumns(tooltip, summary)
    local grid = tooltip.__RatedStatsAchievementGrid
    if not grid then
        grid = CreateFrame("Frame", nil, tooltip)
        grid:EnableMouse(false)
        grid.columns = {}
        tooltip.__RatedStatsAchievementGrid = grid
    end
    grid:Hide()

    local _, fontHeight = GameTooltipText:GetFont()
    if issecretvalue and issecretvalue(fontHeight) then return end
    fontHeight = fontHeight or 12
    if not IsReadableTooltipNumber(fontHeight) or fontHeight <= 0 then return end
    local iconSize = math.max(16, math.ceil(fontHeight * 1.15))
    local gap, rowGap = 8, 2
    local x, index = 0, 0
    for _, col in ipairs(PvpRankColumns) do
        if not col.hidden then
            index = index + 1
            local cell = grid.columns[index]
            if not cell then
                cell = {
                    icons = grid:CreateFontString(nil, "ARTWORK", "GameTooltipText"),
                    value = grid:CreateFontString(nil, "ARTWORK", "GameTooltipText"),
                }
                cell.icons:SetJustifyH("CENTER")
                cell.value:SetJustifyH("CENTER")
                cell.value:SetTextColor(1, 1, 0)
                grid.columns[index] = cell
            end

            local icons, iconCount = "", 1
            if col.hero and col.icons then
                iconCount = #col.icons
                for _, path in ipairs(col.icons) do
                    icons = icons .. MakeIconTag(path, iconSize, 0)
                end
            else
                icons = MakeIconTag(col.icon or "Interface\\Icons\\inv_misc_questionmark", iconSize, 0, col.tint)
            end
            cell.icons:SetText(icons)
            cell.value:SetWidth(0)
            cell.value:SetText(tostring(summary[col.key] or 0))
            local textWidth = cell.value:GetStringWidth()
            if not IsReadableTooltipNumber(textWidth) then return end
            local width = math.ceil(math.max(iconSize * iconCount, textWidth)) + gap
            cell.icons:ClearAllPoints()
            cell.icons:SetPoint("TOPLEFT", grid, "TOPLEFT", x, 0)
            cell.icons:SetSize(width, iconSize + rowGap)
            cell.value:ClearAllPoints()
            cell.value:SetPoint("TOPLEFT", grid, "TOPLEFT", x, -(iconSize + rowGap))
            cell.value:SetSize(width, fontHeight + rowGap)
            cell.icons:Show()
            cell.value:Show()
            x = x + width
        end
    end
    grid:SetSize(x, iconSize + fontHeight + rowGap * 2)
    -- Blizzard's insertion helper also performs arithmetic on frame/line sizes.
    -- Check those before adding any achievement text, so restricted geometry
    -- cannot leave a half-built block behind after leaving a PvP instance.
    local ok, readable = pcall(function()
        local line = tooltip:GetLeftLine(2)
        if not line then return false end
        local spacing = tooltip:GetCustomLineSpacing()
        if issecretvalue and issecretvalue(spacing) then return false end
        return (spacing == nil or IsReadableTooltipNumber(spacing))
            and IsReadableTooltipNumber(line:GetLineHeight())
            and IsReadableTooltipNumber(grid:GetHeight())
            and IsReadableTooltipNumber(grid:GetWidth())
            and IsReadableTooltipNumber(tooltip:GetMinimumWidth())
            and IsReadableTooltipNumber(tooltip:NumLines())
    end)
    if ok and readable then return grid end
end

local function HookAchievementTooltipCleanup(tooltip)
    -- Invalidate queued additions as soon as this tooltip is cleared or reused.
    if not tooltip.__RatedStatsOnHideHooked then
        tooltip.__RatedStatsOnHideHooked = true
        local function ClearAchievementTooltip(tip)
            tip.__RatedStatsLast = nil
            tip.__RatedStatsPendingTooltip = nil
            if tip.__RatedStatsAchievementGrid then
                tip.__RatedStatsAchievementGrid:Hide()
            end
        end
        tooltip:HookScript("OnHide", ClearAchievementTooltip)
        tooltip:HookScript("OnTooltipCleared", ClearAchievementTooltip)
    end
end

local function AddAchievementInfoToTooltip(tooltip, overrideName, overrideRealm)
    -- Keep player achievements off every tooltip while inside instanced PvP.
    local _, instanceType = IsInInstance()
    if instanceType == "pvp" or instanceType == "arena" then return end
    HookAchievementTooltipCleanup(tooltip)

    -- Midnight: tooltip:GetUnit() can internally touch secret tooltipData.type and error.
    -- Never let that propagate and kill the UI.
    local unit
    local okGetUnit, _, u = pcall(tooltip.GetUnit, tooltip)
    if okGetUnit then
        unit = u
    end
    local name, realm

    if unit and SafeUnitIsPlayer(unit) then
        local okFullName, n, r = pcall(UnitFullName, unit)
        if okFullName then
            name, realm = n, r
        end
    else
        name, realm = overrideName, overrideRealm
    end

    if not name or type(name) ~= "string" then return end
    realm = realm or GetRealmName()

    local okRealm, normRealm = pcall(NormalizeRealmSlug, realm)
    if not okRealm or not normRealm then return end

    local okKey, tooltipKey = pcall(function()
        return NormalizeCharacterKey(name .. "-" .. normRealm)
    end)
    if not okKey or not tooltipKey then return end

    -- Avoid adding twice for same target, but allow refreshes
    if tooltip.__RatedStatsLast == tooltipKey then return end

    -- look up our per-char database and bail out if Achiev is off
    local playerKey = UnitName("player") .. "-" .. GetRealmName()
    local db  = RSTATS.Database[playerKey]
	local module = "RatedStats_Achiev"
    if C_AddOns.GetAddOnEnableState(module, nil) == 0 then
        return
    end

    if achievementCache[tooltipKey] == nil then
        local entry = LookupRegionEntry(tooltipKey)
        if entry then
            achievementCache[tooltipKey] = GetPvpAchievementSummary(entry)
        else
            achievementCache[tooltipKey] = { summary = {}, highest = nil }
        end
    end

    local result = achievementCache[tooltipKey]
    -- Safety: never allow non-table cache entries to break the tooltip
    if type(result) ~= "table" then
        result = { summary = {}, highest = nil }
        achievementCache[tooltipKey] = result
    end
	local summary = result.summary or {}
	local highest = result.highest

    local hasAnyHistory = false
    for _, col in ipairs(PvpRankColumns) do
        if not col.hidden then
            if summary[col.key] and summary[col.key] > 0 then
                hasAnyHistory = true
                break
            end
        end
    end

    local grid
    if hasAnyHistory then
        grid = PrepareAchievementColumns(tooltip, summary)
        if not grid then return end
    end

    tooltip:AddLine("|cffb69e86Rated Stats - Achievements|r")
    tooltip:AddLine("----------------------------")
	
    if highest then
        tooltip:AddLine("|cff00ff00Highest PvP Rank:|r " .. highest)
    else
        tooltip:AddLine("|cffff0000No History / Not Seen in Bracket|r")
    end

    if grid then
        GameTooltip_InsertFrame(tooltip, grid)
    end

    tooltip.__RatedStatsLast = tooltipKey
    tooltip:Show()
end

local function AfterAchievementTooltip(tooltip, callback)
    HookAchievementTooltipCleanup(tooltip)
    local request = {}
    local owner = tooltip:GetOwner()
    tooltip.__RatedStatsPendingTooltip = request
    C_Timer.After(0.5, function()
        if tooltip.__RatedStatsPendingTooltip ~= request then return end
        tooltip.__RatedStatsPendingTooltip = nil
        if not tooltip:IsShown() or tooltip:GetOwner() ~= owner then return end
        callback()
    end)
end

local function QueueUnitAchievementTooltip(tooltip, name, realm)
    AfterAchievementTooltip(tooltip, function()
        local ok, _, unit = pcall(tooltip.GetUnit, tooltip)
        if not ok or not SafeUnitIsPlayer(unit) then return end
        local okName, currentName, currentRealm = pcall(UnitFullName, unit)
        if not okName then return end
        if issecretvalue and (issecretvalue(currentName) or issecretvalue(currentRealm)
            or issecretvalue(name) or issecretvalue(realm)) then return end
        if currentName ~= name or (currentRealm or GetRealmName()) ~= realm then return end
        AddAchievementInfoToTooltip(tooltip)
    end)
end

-- Export for other Rated Stats modules to reuse the exact same tooltip.
_G.RSTATS_Achiev_AddAchievementInfoToTooltip = function(tooltip, name, realm)
    if not tooltip or type(name) ~= "string" or name == "" then return end
    AddAchievementInfoToTooltip(tooltip, name, realm)
end

-- Minimal ScrollBoxUtil helper (mirrors Raider.IO core.lua)
local ScrollBoxUtil = {}

function ScrollBoxUtil:OnViewFramesChanged(scrollBox, callback)
    if not scrollBox then return end
    if scrollBox.GetFrames then
        local frames = scrollBox:GetFrames()
        if frames then
            callback(frames, scrollBox)
        end
        scrollBox:RegisterCallback(ScrollBoxListMixin.Event.OnUpdate, function()
            local updated = scrollBox:GetFrames()
            if updated then
                callback(updated, scrollBox)
            end
        end)
    end
end

local lastTooltipUnit = nil

-- Defer hook until player is fully in the game
local tooltipWatcher = CreateFrame("Frame")
tooltipWatcher:RegisterEvent("PLAYER_LOGIN")
tooltipWatcher:RegisterEvent("UPDATE_MOUSEOVER_UNIT")
tooltipWatcher:RegisterEvent("PLAYER_TARGET_CHANGED")
tooltipWatcher:RegisterEvent("PLAYER_FOCUS_CHANGED")

tooltipWatcher:SetScript("OnEvent", function(_, event)
    if event == "PLAYER_LOGIN" then

        -- Table to cache the most recent applicant names for use in tooltips
        local recentApplicants = {}

        -- Capture real applicant names when players apply to *your* listing
        local appWatcher = CreateFrame("Frame")
        appWatcher:RegisterEvent("LFG_LIST_APPLICATION_STATUS_UPDATED")
        appWatcher:SetScript("OnEvent", function(_, _, applicantID, status)
            if status ~= "applied" then return end
            local activeEntry = C_LFGList.GetActiveEntryInfo()
            if not activeEntry or not activeEntry.activityID then return end

            local appInfo = C_LFGList.GetApplicantInfo(applicantID)
            if not appInfo then return end
            for i = 1, appInfo.numMembers do
                local fullName = select(1, C_LFGList.GetApplicantMemberInfo(applicantID, i))
                if fullName and fullName ~= "" then
                    recentApplicants[applicantID .. "-" .. i] = fullName
                end
            end
        end)

		-- Hook 1: General player units (includes mouseover, target, focus)
		hooksecurefunc(GameTooltip, "SetUnit", function(tooltip)
            local unit
            local ok, _, u = pcall(tooltip.GetUnit, tooltip)
            if ok then unit = u end
			if not unit or not SafeUnitIsPlayer(unit) then return end
		
			local name, realm = UnitFullName(unit)
			realm = realm or GetRealmName()
		
            -- Only append if the same player tooltip survives the delay.
            QueueUnitAchievementTooltip(tooltip, name, realm)
		end)
		
		-- Hook 2: Ensure the player's own tooltip *always* updates cleanly
		hooksecurefunc(GameTooltip, "SetUnit", function(tooltip, unit)
            if unit and type(unit) == "string" and issecretvalue and issecretvalue(unit) and scrubsecretvalues then
                local ok, clean = pcall(scrubsecretvalues, unit)
                if ok then unit = clean else return end
            end
            if not unit then return end
			if UnitIsUnit(unit, "player") then
				local name, realm = UnitFullName("player")
				realm = realm or GetRealmName()
--				tooltip.__RatedStatsLast = nil -- force refresh
				if tooltip:IsShown() then
					AddAchievementInfoToTooltip(tooltip, name, realm)
				end
			end
		end)

		-- Hook UnitFrame mouseovers (party/raid frames etc.)
		hooksecurefunc("UnitFrame_OnEnter", function(self)
            if not self or not self.unit then return end
            if not SafeUnitIsPlayer(self.unit) then return end
            if GameTooltip:IsForbidden() then return end  -- prevents blink + hide cycle

            -- Blizzard suppresses CompactUnitFrame tooltips depending on UI settings.
            -- Force the tooltip to exist so our addon can append lines.
            if not GameTooltip:IsShown() then
               GameTooltip:SetOwner(self, "ANCHOR_RIGHT")
               GameTooltip:SetUnit(self.unit)
            end

			local name, realm = UnitFullName(self.unit)
			realm = realm or GetRealmName()
		
			-- Delay a touch to ensure tooltip lines are added
--			C_Timer.After(0.5, function()
				if GameTooltip:IsShown() then
					AddAchievementInfoToTooltip(GameTooltip, name, realm)
				end
--			end)
		end)

		-- Hook CompactUnitFrame mouseovers (used by modern party/raid/enemy frames)
		if TooltipDataProcessor then
			TooltipDataProcessor.AddTooltipPostCall(Enum.TooltipDataType.Unit, function(tooltip, data)
				if not tooltip or not data or not data.unit then return end

				if not SafeUnitIsPlayer(data.unit) then return end

				local okFull, name, realm = pcall(UnitFullName, data.unit)
                if not okFull or type(name) ~= "string" then return end

				realm = realm or GetRealmName()
				if name and realm then
					AddAchievementInfoToTooltip(tooltip, name, realm)
				end
			end)
		else
			-- Fallback: use general GameTooltip::SetUnit hook if TooltipDataProcessor unavailable
			hooksecurefunc(GameTooltip, "SetUnit", function(tooltip)
                local unit
                local ok, _, u = pcall(tooltip.GetUnit, tooltip)
                if ok then unit = u end
                if unit and SafeUnitIsPlayer(unit) then
					local name, realm = UnitFullName(unit)
					realm = realm or GetRealmName()
                    QueueUnitAchievementTooltip(tooltip, name, realm)
				end
			end)
		end

        -- Hook LFG tooltips
        hooksecurefunc("LFGListUtil_SetSearchEntryTooltip", function(tooltip, resultID)
            local _, _, name, _, _, _, _, _, _, _, _, leaderName = C_LFGList.GetSearchResultInfo(resultID)
            if leaderName then
                local realm = GetNormalizedRealmName() or GetRealmName()

                -- Delay to ensure other tooltip extensions (e.g., RaiderIO) have run
                AfterAchievementTooltip(tooltip, function()
                    if tooltip and tooltip:IsShown() then
                        -- Ensure correct anchor if needed
                        if not tooltip:GetOwner() then
                            tooltip:SetOwner(UIParent, "ANCHOR_CURSOR")
                        end
                        tooltip:AddLine(" ")
                        -- Append your achievement info
                        AddAchievementInfoToTooltip(tooltip, leaderName, realm)
                    end
                end)
            end
        end)

        -- Hook applicant tooltip popout (like Raider.IO)
        local function TryHookApplicantTooltip()
            local mixin = _G.TooltipLFGApplicantMixin
            if type(mixin) == "table" and mixin.SetApplicantMember then
                hooksecurefunc(mixin, "SetApplicantMember", function(self, applicantID, memberIdx)
                    AfterAchievementTooltip(self, function()
                        -- Prefer the full name captured from the application event
                        local fullName = recentApplicants[applicantID .. "-" .. memberIdx]
                        if not fullName or fullName == "" then
                            fullName = select(1, C_LFGList.GetApplicantMemberInfo(applicantID, memberIdx))
                        end

                        if fullName and fullName ~= "" then
                            local baseName, realm = fullName:match("^([^-]+)%-(.+)$")
                            baseName = baseName or fullName
                            realm = realm or GetRealmName()
                            AddAchievementInfoToTooltip(self, baseName, realm)
                        end
                    end)
                end)
                return true
            end
            return false
        end

        -- Keep retrying until the mixin exists
        local function WaitForMixin()
            if not TryHookApplicantTooltip() then
                C_Timer.After(0.5, WaitForMixin)
            end
        end
        C_Timer.After(0.5, WaitForMixin)

        -- Hook CommunitiesFrame (Guild Roster) ScrollBox row tooltips
        local function HookCommunitiesGuildRows()
            local container = CommunitiesFrame and CommunitiesFrame.MemberList and CommunitiesFrame.MemberList.ScrollBox
            if not container then return end

            local function HookRow(frame)
                if frame.__ratedStatsHooked then return end
                frame.__ratedStatsHooked = true

                frame:HookScript("OnEnter", function(self)
                    -- Do not touch guild roster names once a PvP match is engaged.
                    if IsMatchPastPreGame and IsMatchPastPreGame() then
                        return
                    end
                    local info = self.memberInfo
                    if not info or not info.name then return end
                    if type(info.name) ~= "string" then return end
                    if issecretvalue and issecretvalue(info.name) then return end

                    local name, realm = info.name:match("^([^-]+)%-(.+)$")
                    name = name or info.name
                    realm = realm or GetRealmName()
                    AddAchievementInfoToTooltip(GameTooltip, name, realm)
                end)
            end

            container:RegisterCallback("OnAcquiredFrame", function(_, frame)
                if type(frame) == "table" and frame.GetObjectType then
                    HookRow(frame)
                end
            end, true)
        end

        C_Timer.After(0.5, HookCommunitiesGuildRows)

        -- Hook applicant rows in LFG
        local function HookApplicantFrames()
            local scrollBox = LFGListFrame and LFGListFrame.ApplicationViewer and LFGListFrame.ApplicationViewer.ScrollBox
            if not scrollBox or not scrollBox.GetFrames then
                C_Timer.After(0.5, HookApplicantFrames)
                return
            end

            local hooked = {}
            local function OnEnter(self)
                if self.applicantID and self.Members then
                    for _, member in pairs(self.Members) do
                        if not hooked[member] then
                            hooked[member] = true
                            member:HookScript("OnEnter", function(memberFrame)
                                local applicantID = memberFrame:GetParent().applicantID
                                local idx = memberFrame.memberIdx or 1
                                local fullName = recentApplicants[applicantID .. "-" .. idx]

                                -- Fallback if cache missed
                                if (not fullName or fullName == "") and applicantID then
                                    fullName = select(1, C_LFGList.GetApplicantMemberInfo(applicantID, idx))
                                end

                                if fullName and fullName ~= "" then
                                    local baseName, realm = fullName:match("^([^-]+)%-(.+)$")
                                    baseName = baseName or fullName
                                    realm = realm or GetRealmName()
                                    AddAchievementInfoToTooltip(GameTooltip, baseName, realm)
                                end
                            end)
                            member:HookScript("OnLeave", function() GameTooltip:Hide() end)
                        end
                    end
                elseif self.memberIdx then
                    local parent = self:GetParent()
                    local applicantID = parent and parent.applicantID
                    local idx = self.memberIdx
                    local fullName = applicantID and recentApplicants[applicantID .. "-" .. idx]
                    if (not fullName or fullName == "") and applicantID then
                        fullName = select(1, C_LFGList.GetApplicantMemberInfo(applicantID, idx))
                    end
                    if fullName and fullName ~= "" then
                        local baseName, realm = fullName:match("^([^-]+)%-(.+)$")
                        baseName = baseName or fullName
                        realm = realm or GetRealmName()
                        AddAchievementInfoToTooltip(GameTooltip, baseName, realm)
                    end
                end
            end

            local frames = scrollBox:GetFrames()
            if not frames or #frames == 0 then
                C_Timer.After(0.5, HookApplicantFrames)
                return
            end

			local function HookRow(frame)
				if not frame or hooked[frame] then return end
				hooked[frame] = true
				frame:HookScript("OnEnter", OnEnter)
				frame:HookScript("OnLeave", function() GameTooltip:Hide() end)
			end
			
			for _, frame in ipairs(frames) do
				HookRow(frame)
			end
			
			scrollBox:RegisterCallback("OnAcquiredFrame", function(_, frame)
				HookRow(frame)
			end, true)
        end

        C_Timer.After(0.5, HookApplicantFrames)

	elseif event == "UPDATE_MOUSEOVER_UNIT" then
		if not UnitExists("mouseover") or not SafeUnitIsPlayer("mouseover") then
			return
		end
	
		-- Safely get mouse focus for all modern WoW versions
		local mf = GetMouseFocus and GetMouseFocus()
			or (UIParent and UIParent.GetMouseFocus and UIParent:GetMouseFocus())
			or TheMouseFocus
	
		-- Prevent double/triple injections on unitframes (party/raid/arena/nameplate)
		if mf and (mf.unit or mf.displayedUnit or (mf.GetUnit and mf:GetUnit())) then
			return
		end
	
		if GameTooltip:IsShown() then
			local name, realm = UnitFullName("mouseover")
			realm = realm or GetRealmName()
			AddAchievementInfoToTooltip(GameTooltip, name, realm)
		end
--
--    elseif event == "PLAYER_TARGET_CHANGED" then
--        if UnitExists("target") and UnitIsPlayer("target") then
--            GameTooltip:SetUnit("target")
--        end
--
--    elseif event == "PLAYER_FOCUS_CHANGED" then
--        if UnitExists("focus") and UnitIsPlayer("focus") then
--            GameTooltip:SetUnit("focus")
--        end
    end
end) -- closes f:SetScript

-- === RatedStats: LFG Search Popout (Leader) → Append Achievements ===
-- Additive, self-contained; waits for LFG code to load, then appends our block.
do
    local function AppendLeaderAchievements(tooltip, resultID)
        if not tooltip or not resultID or type(AddAchievementInfoToTooltip) ~= "function" then return end

        -- Retail 11.x returns a table; older builds returned varargs. Handle both.
        local info = C_LFGList.GetSearchResultInfo(resultID)
        local leaderName
        if type(info) == "table" then
            leaderName = info.leaderName
        else
            local _1,_2,_3,_4,_5,_6,_7,_8,_9,_10,_11,_leader = C_LFGList.GetSearchResultInfo(resultID)
            leaderName = _leader
            info = nil
        end
        if not leaderName or leaderName == "" then return end

        -- Parse "Name-Realm" if present; never assume our realm.
        local baseName, realm = leaderName, nil
        if string.find(leaderName, "-", 1, true) then
            baseName, realm = leaderName:match("^([^-]+)%-(.+)$")
            baseName = baseName or leaderName
        end
        realm = (realm or (info and info.leaderRealm) or GetRealmName()):gsub("%s+", "")

        -- Let Blizzard/other addons build their lines first, then append ours.
        AfterAchievementTooltip(tooltip, function()
            if tooltip:IsShown() then
                AddAchievementInfoToTooltip(tooltip, baseName, realm)
            end
        end)
    end

    -- Defer until LFG function exists (no edits to your existing init flow).
    local function TryHook()
        if type(_G.LFGListUtil_SetSearchEntryTooltip) == "function" then
            hooksecurefunc("LFGListUtil_SetSearchEntryTooltip", AppendLeaderAchievements)
            return true
        end
    end

    local waiter = CreateFrame("Frame")
    waiter:RegisterEvent("PLAYER_LOGIN")
    waiter:SetScript("OnEvent", function(self)
        local function poll()
            if not TryHook() then
                C_Timer.After(0.5, poll)
            else
                self:UnregisterAllEvents()
            end
        end
        poll()
    end)
end

-----------------------------------------------------------
-- RatedStats: PvP Queue and Instance Announcements
-----------------------------------------------------------

local function GetMySettings()
    local key = UnitName("player") .. "-" .. GetRealmName()
    local db = RSTATS and RSTATS.Database and RSTATS.Database[key]
    return db and db.settings or nil
end

-- Dropdown values:
-- 1=self (print), 2=party, 3=instance, 4=say, 5=yell
local function GetAnnounceTargetForCurrentMatch()
    local settings = GetMySettings()
    if not settings then
        return 1
    end

    if C_PvP and (
        (C_PvP.IsRatedSoloShuffle and C_PvP.IsRatedSoloShuffle()) or
        (C_PvP.IsSoloShuffle and C_PvP.IsSoloShuffle()) or
        (C_PvP.IsBrawlSoloShuffle and C_PvP.IsBrawlSoloShuffle())
    ) then
        return settings.achievAnnounceSS or 3
    end

    local inInstance, instanceType = IsInInstance()
    if inInstance and instanceType == "arena" then
        local enemyCount = pendingArenaBracket or ((GetNumArenaOpponentSpecs and GetNumArenaOpponentSpecs()) or 0)
        if enemyCount == 2 then
            return settings.achievAnnounce2v2 or 2
        elseif enemyCount == 3 then
            return settings.achievAnnounce3v3 or 2
        end
        return settings.achievAnnounce3v3 or settings.achievAnnounce2v2 or 2
    end

    if C_PvP and (C_PvP.IsRatedBattleground and C_PvP.IsRatedBattleground()) then
        return settings.achievAnnounceRBG or 1
    end

    if C_PvP and (C_PvP.IsSoloRBG and C_PvP.IsSoloRBG()) then
        return settings.achievAnnounceRBGB or 1
    end

    -- Random BG / unknown: keep it self to avoid spam.
    return 1
end

local function ResolveChatChannelFromTarget(target)
    -- 0=none, 1=self, 2=party, 3=instance, 4=say, 5=yell, 6=raid, 7=party(only5)
    if target == 0 or target == nil then
        return nil
    end

    if target == 2 then
        -- PARTY means PARTY
        if IsInGroup() then return "PARTY" end
        return nil
    end

    if target == 3 then
        -- INSTANCE means instance group chat when available.
        if IsInGroup(LE_PARTY_CATEGORY_INSTANCE) then return "INSTANCE_CHAT" end
        return nil
    end

    if target == 4 then return "SAY" end
    if target == 5 then return "YELL" end

    if target == 6 then
        if IsInRaid() then return "RAID" end
        -- If someone selects RAID while not in a raid, fall back to PARTY if grouped.
        if IsInGroup() then return "PARTY" end
        return nil
    end

    if target == 7 then
        -- Party (only 5): only send if we're actually a party-sized group.
        if IsInRaid() then return nil end
        if IsInGroup() then
            local n = GetNumGroupMembers()
            if n and n <= 5 then
                return "PARTY"
            end
        end
        return nil
    end

    return nil
end

local function GetExpectedRatedRosterSize()
    if C_PvP and C_PvP.IsRatedBattleground and C_PvP.IsRatedBattleground() then
        return 20
    end

    if C_PvP and C_PvP.IsSoloRBG and C_PvP.IsSoloRBG() then
        return 16
    end

    return nil
end

local function HasFullRatedScoreboardRoster()
    local expected = GetExpectedRatedRosterSize()
    if not expected then return false end

    local numScores = GetNumBattlefieldScores()
    if not numScores or numScores < expected then
        return false
    end

    local myFaction = UnitFactionGroup("player")
    local friendlyCount, enemyCount = 0, 0

    for i = 1, numScores do
        local name, _, _, _, _, factionIndex = GetBattlefieldScore(i)
        if name and factionIndex ~= nil then
            local faction = (factionIndex == 0) and "Horde" or "Alliance"
            if faction == myFaction then
                friendlyCount = friendlyCount + 1
            else
                enemyCount = enemyCount + 1
            end
        end
    end

    return (friendlyCount + enemyCount) == expected and friendlyCount > 0 and enemyCount > 0
end

local function IsMatchPastPreGame()
    if not (C_PvP and C_PvP.GetActiveMatchState and Enum and Enum.PvPMatchState) then
        return false
    end

    local state = C_PvP.GetActiveMatchState()

    return state == Enum.PvPMatchState.Engaged
        or state == Enum.PvPMatchState.PostRound
        or state == Enum.PvPMatchState.Complete
end

local function AnnounceLine(message, target)
    if not message or message == "" then return end

    if target == 0 then
        return
    end

    if target == 1 then
        print(message)
        return
    end

    local channel = ResolveChatChannelFromTarget(target)
    if not channel then
        return
    end

    -- Chat has strict length limits; your padded formats can exceed them.
    if #message > 250 then
        message = message:gsub("%s%s+", " ")
    end
    if #message > 250 then
        return
    end
    if InCombatLockdown and InCombatLockdown() then
        return
    end

    pcall(C_ChatInfo.SendChatMessage, message, channel, nil, nil)
end

local function PrintPartyAchievements()
    local settings = GetMySettings()
    if settings and settings.achievAnnounceOnQueue == false then return end

    if not IsInGroup() then return end

    local target = GetAnnounceTargetForCurrentMatch()
    if not target or target == 0 then return end

    AnnounceLine("Rated Stats - Achievements for Group", target)

    local function AnnounceMember(baseName, realm)
        if not baseName or baseName == "" then return end
        realm = realm or GetRealmName()
        local normRealm = NormalizeRealmSlug(realm)
        local fullName  = NormalizeCharacterKey(baseName .. "-" .. normRealm)

        local cached = achievementCache[fullName]
        if not cached then
            local entry = LookupRegionEntry(fullName)
            if entry then
                cached = GetPvpAchievementSummary(entry)
                achievementCache[fullName] = cached
            end
        end

        local label = cached and cached.label or "Not Seen in Bracket"
        local msg = " - " .. baseName .. ": " .. label

        AnnounceLine(msg, target)
    end

    if IsInRaid() then
        for i = 1, GetNumGroupMembers() do
            local name = GetRaidRosterInfo(i)
            if name then
                local baseName, realm = name:match("^([^-]+)%-(.+)$")
                baseName = baseName or name
                AnnounceMember(baseName, realm)
            end
        end
    else
        -- In a party, iterate party units (party1..party4) + include player.
        local myName, myRealm = UnitFullName("player")
        AnnounceMember(myName, myRealm)

        for i = 1, GetNumSubgroupMembers() do
            local unit = "party" .. i
            if UnitExists(unit) then
                local baseName, realm = UnitFullName(unit)
                baseName = baseName or name
                AnnounceMember(baseName, realm)
            end
        end
    end
end

-- Queue join announces disabled; instance-based logic handles this now.
local RatedQueueTriggers = {}

-- === Queue watcher: fires once per queue start ===
local queueState = { "none", "none", "none" }
local queueWatcher = CreateFrame("Frame")
-- queueWatcher:RegisterEvent("UPDATE_BATTLEFIELD_STATUS")
queueWatcher:RegisterEvent("PVPQUEUE_ANYWHERE_SHOW")
queueWatcher:RegisterEvent("CHAT_MSG_SYSTEM")

local lastQueued = 0
local lastAllowedQueueMsg = 0

queueWatcher:SetScript("OnEvent", function(_, event, ...)
    local now = GetTime()

    -- System message check: only fire on exact PvP queue names
    if event == "CHAT_MSG_SYSTEM" then
        local msg = ...
        -- Midnight/PTR: CHAT_MSG_SYSTEM payload can be a "secret" value; never use it as a table key.
        if not msg or type(msg) ~= "string" then return end
        if issecretvalue and issecretvalue(msg) then return end
		if RatedQueueTriggers[msg] then
            lastQueued = now
            lastAllowedQueueMsg = now
            C_Timer.After(1.0, PrintPartyAchievements)
        end
        return
    end

    -- Skip if still cooling down from last queue trigger
    if (now - lastQueued) < 10 then return end

    -- Skip if we've entered or are still inside an active PvP match
    local inInstance, instanceType = IsInInstance()
    if (inInstance and (instanceType == "pvp" or instanceType == "arena")) then return end

    -- Skip if a match became active recently (still resolving rounds)
    if (now - lastMatchActive) < 60 then return end

    -- Check all PvP queues
    for i = 1, 3 do
        local status = select(1, GetBattlefieldStatus(i))
        -- Fire only when transitioning into queued
        if status == "queued" and queueState[i] ~= "queued" then
            -- Only allow battlefield-triggered prints if we *just* saw an allowed queue message
            if (now - lastAllowedQueueMsg) > 5 then
                queueState[i] = status
                break
            end
            queueState[i] = "queued"
            lastQueued = now
            C_Timer.After(1.0, PrintPartyAchievements)
            return
        end

        -- Update state (must always run)
        queueState[i] = status
    end
end)

-----------------------------------------------------------
-- RatedStats: Post Team Summary after entering PvP instance
-----------------------------------------------------------

local function PostPvPTeamSummary()
    if not IsInInstance() then return end
    local inInstance, instanceType = IsInInstance()
    if not (inInstance and (instanceType == "pvp" or instanceType == "arena")) then return end

    local myTeam = {}
    local enemyTeam = {}
    local seenEnemies = {}

    local function collectTeamData(unitPrefix, count, target)
        for i = 1, count do
            local unit = unitPrefix .. i
            if UnitExists(unit) and SafeUnitIsPlayer(unit) and not UnitIsUnit(unit, "player") then
                local name, realm = UnitFullName(unit)
                realm = realm or GetRealmName()
                local normRealm = NormalizeRealmSlug(realm)
                local fullName  = NormalizeCharacterKey(name .. "-" .. normRealm)
                local cached = achievementCache[fullName]
                if not cached then
                    local entry = LookupRegionEntry(fullName)
                    if entry then
                        cached = GetPvpAchievementSummary(entry)
                        achievementCache[fullName] = cached
                    end
                end
                local label = cached and cached.label or "Not Seen in Bracket"
                table.insert(target, name .. " - " .. label)
            end
        end
    end

    -- Use 'party' units for small groups (arena / shuffle), 'raid' for Rated BGs
    if IsInRaid() then
        collectTeamData("raid", GetNumGroupMembers(), myTeam)
    else
        collectTeamData("party", GetNumGroupMembers() - 1, myTeam)
    end
    
    -- Only add yourself manually if you weren’t included by party/raid units
    local name, realm = UnitFullName("player")
    realm = realm or GetRealmName()
    local normRealm = NormalizeRealmSlug(realm)
    local fullName  = NormalizeCharacterKey(name .. "-" .. normRealm)
    local foundSelf = false
    for _, member in ipairs(myTeam) do
        if member:lower():find(fullName, 1, true) then
            foundSelf = true
            break
        end
    end
    if not foundSelf then
        local cached = achievementCache[fullName]
        if not cached then
            local entry = LookupRegionEntry(fullName)
            if entry then
                cached = GetPvpAchievementSummary(entry)
                achievementCache[fullName] = cached
            end
        end
        local label = cached and cached.label or "Not Seen in Bracket"
        local baseName = name
        table.insert(myTeam, 1, baseName .. " - " .. label)
    end

    local function addScoreboardPlayer(name, isEnemy)
        if not name or type(name) ~= "string" then return end

        local baseName, realm = name:match("^([^-]+)%-(.+)$")
        baseName = baseName or name
        if not baseName or baseName == "" then return end

        realm = realm or GetRealmName()

        local okRealm, normRealm = pcall(NormalizeRealmSlug, realm)
        if not okRealm or not normRealm then return end

        local okFull, fullName = pcall(function()
            return NormalizeCharacterKey(baseName .. "-" .. normRealm)
        end)
        if not okFull or not fullName then return end

        if seenEnemies[fullName] then return end

        local cached = achievementCache[fullName]
        if not cached then
            local entry = LookupRegionEntry(fullName)
            if entry then
                cached = GetPvpAchievementSummary(entry)
                achievementCache[fullName] = cached
            end
        end

        local label = cached and cached.label or "Not Seen in Bracket"

        if isEnemy then
            seenEnemies[fullName] = true
            table.insert(enemyTeam, baseName .. " - " .. label)
        end
    end

    -- Attempt enemy team collection (only works in rated battlegrounds/shuffle)
    local function addEnemy(unit)
        if not UnitExists(unit) or not SafeUnitIsPlayer(unit) or UnitIsFriend("player", unit) then return end
        local name, realm = UnitFullName(unit)
        realm = realm or GetRealmName()

        -- Midnight: enemy unit names can be "secret" (cannot be indexed/used in string ops).
        -- Try a safer fallback; if still unavailable/secret, skip cleanly.
        if not name or type(name) ~= "string" then
            local raw = GetUnitName(unit, true) -- can be "Name-Realm"
            if raw and type(raw) == "string" then
                local n, r = raw:match("^([^-]+)%-(.+)$")
                n = n or raw
                name = n
                if r and r ~= "" then
                    realm = r
                end
            end
        end
        if not name or type(name) ~= "string" then return end

        local okRealm, normRealm = pcall(NormalizeRealmSlug, realm)
        if not okRealm or not normRealm then return end

        local okFull, fullName = pcall(function()
            return NormalizeCharacterKey(name .. "-" .. normRealm)
        end)
        if not okFull or not fullName then return end

        local cached = achievementCache[fullName]
        if seenEnemies[fullName] then return end  -- skip duplicates
        seenEnemies[fullName] = true
        if not cached then
            local entry = LookupRegionEntry(fullName)
            if entry then
                cached = GetPvpAchievementSummary(entry)
                achievementCache[fullName] = cached
            end
        end
        local label = cached and cached.label or "Not Seen in Bracket"
        local baseName = name
        table.insert(enemyTeam, baseName .. " - " .. label)
    end

    if instanceType == "arena" or (C_PvP and C_PvP.IsRatedSoloShuffle and C_PvP.IsRatedSoloShuffle()) then
        local numScores = GetNumBattlefieldScores()
        local myFaction = UnitFactionGroup("player")

        if numScores and numScores > 0 then
            for i = 1, numScores do
                local name, _, _, _, _, factionIndex = GetBattlefieldScore(i)
                if name and factionIndex ~= nil then
                    local faction = (factionIndex == 0) and "Horde" or "Alliance"
                    local isEnemy = (faction ~= myFaction)
                    addScoreboardPlayer(name, isEnemy)
                end
            end
        end
    else
        -- Prefer nameplates, but fall back to arena enemies if available
        for i = 1, 20 do addEnemy("nameplate" .. i) end
        for i = 1, 6 do addEnemy("arena" .. i) end
    end

    local target = GetAnnounceTargetForCurrentMatch()
    AnnounceLine("=== Rated Stats - Achievements PvP Summary ===", target)
    if #enemyTeam > 0 then
        AnnounceLine(centerText("My Team", 45) .. " || " .. centerText("Enemy Team", 45), target)
    else
        AnnounceLine(centerText("My Team", 45) .. " || " .. centerText("Enemy Team (unavailable)", 45), target)
    end

    local maxRows = math.max(#myTeam, #enemyTeam)
    for i = 1, maxRows do
        local left = myTeam[i] or ""
        local right = enemyTeam[i] or ""
        if #enemyTeam > 0 then
            AnnounceLine(centerText(left, 45) .. " || " .. centerText(right, 45), target)
        else
            -- Don't spam blank enemy rows; just print our team.
            AnnounceLine(left, target)
        end
    end
end

local instanceWatcher = CreateFrame("Frame")
instanceWatcher:RegisterEvent("PLAYER_ENTERING_WORLD")
instanceWatcher:RegisterEvent("PVP_MATCH_ACTIVE")
instanceWatcher:RegisterEvent("PVP_MATCH_COMPLETE")

instanceWatcher:SetScript("OnEvent", function(_, event, ...)
    local inInstance, instanceType = IsInInstance()

    -- 🔸 PvP Instances (BG / RBG / Blitz)
    if event == "PLAYER_ENTERING_WORLD" then
        hasAnnouncedCurrentMatch = false
        pendingArenaSummary = false
        pendingArenaBracket = nil
        -- exclude arena/skirmish/shuffle; handled by PVP_MATCH_ACTIVE instead
        if inInstance
            and instanceType == "pvp"
            and not IsActiveBattlefieldArena()
            and (
                (C_PvP and C_PvP.IsRatedBattleground and C_PvP.IsRatedBattleground())
                or
                (C_PvP and C_PvP.IsSoloRBG and C_PvP.IsSoloRBG())
            )
        then
            local tries = 0

            local function TryRatedBGAnnounce()
                tries = tries + 1

                if hasAnnouncedCurrentMatch then
                    return
                end

                if not HasFullRatedScoreboardRoster() then
                    if tries < 30 then
                        C_Timer.After(1.0, TryRatedBGAnnounce)
                    end
                    return
                end

                local numScores = GetNumBattlefieldScores()
                if not numScores or numScores <= 0 then
                    if tries < 30 then
                        C_Timer.After(1.0, TryRatedBGAnnounce)
                    end
                    return
                end

                hasAnnouncedCurrentMatch = true

                local myFaction = UnitFactionGroup("player")
                local myTeam, enemyTeam = {}, {}

                for i = 1, numScores do
                    local name, _, _, _, _, factionIndex = GetBattlefieldScore(i)
                    if name and factionIndex ~= nil then
                        local faction = (factionIndex == 0) and "Horde" or "Alliance"
                        local isEnemy = (faction ~= myFaction)

                        local baseName, realm = name:match("^([^-]+)%-(.+)$")
                        baseName = baseName or name
                        realm = realm or GetRealmName()
                        local normRealm = NormalizeRealmSlug(realm)
                        local fullName = NormalizeCharacterKey(baseName .. "-" .. normRealm)

                        local cached = achievementCache[fullName]
                        if not cached then
                            local entry = LookupRegionEntry(fullName)
                            if entry then
                                cached = GetPvpAchievementSummary(entry)
                                achievementCache[fullName] = cached
                            end
                        end

                        local label = cached and cached.label or "Not Seen in Bracket"
                        if isEnemy then
                            table.insert(enemyTeam, string.format("%s - %s", baseName, label))
                        else
                            table.insert(myTeam, string.format("%s - %s", baseName, label))
                        end
                    end
                end

                local target = GetAnnounceTargetForCurrentMatch()
                AnnounceLine("|cffb69e86=== Rated Stats - Achievements ===|r", target)

                local maxRows = math.max(#myTeam, #enemyTeam)
                for i = 1, maxRows do
                    local left = myTeam[i] or ""
                    local right = enemyTeam[i] or ""

                    if myFaction == "Horde" then
                        left = "|cFFFF3333" .. left .. "|r"
                        right = "|cFF3366FF" .. right .. "|r"
                    else
                        left = "|cFF3366FF" .. left .. "|r"
                        right = "|cFFFF3333" .. right .. "|r"
                    end

                    AnnounceLine(string.format("%-45s || %-45s", left, right), target)
                end
            end

            C_Timer.After(1.0, TryRatedBGAnnounce)
        end
    end

    if event == "PVP_MATCH_COMPLETE" then
        if inInstance
            and (instanceType == "arena" or instanceType == "pvp")
            and (
                (C_PvP and C_PvP.IsRatedSoloShuffle and C_PvP.IsRatedSoloShuffle())
                or
                (C_PvP and C_PvP.IsRatedArena and C_PvP.IsRatedArena() and not IsArenaSkirmish())
            )
            and pendingArenaSummary
            and not hasAnnouncedCurrentMatch
        then
            pendingArenaSummary = false
            hasAnnouncedCurrentMatch = true
            C_Timer.After(0.01, PostPvPTeamSummary)
        end
        return
    end

    pendingArenaSummary = false
    pendingArenaBracket = nil
    -- 🔸 Arenas / Solo Shuffle
    if event == "PVP_MATCH_ACTIVE" then
        if inInstance
            and (instanceType == "arena" or instanceType == "pvp")
            and (
                (C_PvP and C_PvP.IsRatedSoloShuffle and C_PvP.IsRatedSoloShuffle())
                or
                (C_PvP and C_PvP.IsRatedArena and C_PvP.IsRatedArena() and not IsArenaSkirmish())
            )
        then
            lastMatchActive = GetTime()
            pendingArenaSummary = true
            pendingArenaBracket = (GetNumArenaOpponentSpecs and GetNumArenaOpponentSpecs()) or nil
        end
    end
end)

-- ---------------------------------------------------------------------------
-- Minimal public helpers for RatedStats UI (icon + tooltip reuse)
-- ---------------------------------------------------------------------------

-- Allow RatedStats to reuse the exact tooltip block we already generate.
_G.RSTATS_Achiev_AddAchievementInfoToTooltip = AddAchievementInfoToTooltip

-- Return: iconPath, highestText
-- iconPath is taken from the same PvpRankColumns you use in the tooltip.
_G.RSTATS_Achiev_GetHighestPvpRank = function(fullName)
    if type(fullName) ~= "string" or fullName == "" then return nil end

    local baseName, realm = fullName:match("^([^-]+)%-(.+)$")
    baseName = baseName or fullName
    if not baseName or baseName == "" then return nil end
    realm = realm or GetRealmName()

    local normRealm = NormalizeRealmSlug(realm or "")
    local key = NormalizeCharacterKey(baseName .. "-" .. normRealm)

    -- prime cache the same way the tooltip does
    local result = achievementCache[key]
    if result == nil then
        local entry = LookupRegionEntry(key)
        if entry then
            result = GetPvpAchievementSummary(entry)
            achievementCache[key] = result
        else
            -- Keep cache shape consistent with the tooltip’s expectations
            result = { summary = {}, highest = nil }
            achievementCache[key] = result
            return nil
        end
    end

    if type(result) ~= "table" or not result.highest then
        return nil
    end

    if not result or not result.highest then return nil end

    local highest = result.highest
    local highestLower = highest:lower()

    -- Find the same icon family your tooltip rows are based on.
    local iconPath
    local iconTint

    for _, col in ipairs(PvpRankColumns) do
        if col.prefix and highestLower:find(col.prefix:lower(), 1, true) then
            iconPath = col.icon or (col.icons and col.icons[1])
            iconTint = col.tint
            break
        end
        if col.r1 and col.icons then
            for _, r1 in ipairs(R1Titles) do
                if highestLower == r1:lower() then
                    iconPath = col.icons[1]
                    break
                end
            end
            if iconPath then break end
        end
        if col.glad and col.icons then
            for _, g in ipairs(GladTitles) do
                if highestLower == g:lower() then
                    iconPath = col.icons[1]
                    break
                end
            end
            if iconPath then break end
        end
        if col.hero and col.icons then
            for _, h in ipairs(HeroTitles) do
                if highestLower:find(h:lower(), 1, true) then
                    iconPath = col.icons[1]
                    break
                end
            end
            if iconPath then break end
        end
    end

    return iconPath, highest, iconTint
end
