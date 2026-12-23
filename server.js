const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');
const os = require('os');
const fs = require('fs');
const sqlite3 = require('sqlite3').verbose();

const app = express();
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: "*" } });

app.use(express.static(__dirname));

// --- 多租户核心：全局赛事字典 ---
const tournaments = {};

function getT(code) {
    if (!tournaments[code]) {
        tournaments[code] = {
            courtQueues: {},
            maxCourts: 6,
            activeMatches: {},
            allMatches: {},
            globalTournamentName: "2026年体育赛事",
            registrations: {},
            tieBlindBuffers: {},
            revealedTieData: {},
            availableGroups: ["初中组", "高中组", "小学甲组", "小学乙组"],
            registrationDeadline: "",
            tournamentsState: null
        };
    }
    return tournaments[code];
}

// --- SQLite 数据库初始化与持久化 ---
const DB_DIR = process.env.DB_DIR || __dirname;
const DB_PATH = path.join(DB_DIR, 'sports_data.db');
if (!fs.existsSync(DB_DIR)) fs.mkdirSync(DB_DIR, { recursive: true });
const db = new sqlite3.Database(DB_PATH);

db.serialize(() => {
    db.run("PRAGMA journal_mode = WAL;");
    db.run("PRAGMA synchronous = NORMAL;");
    db.run("CREATE TABLE IF NOT EXISTS matches (code TEXT, id TEXT, data TEXT, PRIMARY KEY(code, id))");
    db.run("CREATE TABLE IF NOT EXISTS registrations (code TEXT, unit TEXT, data TEXT, PRIMARY KEY(code, unit))");
    db.run("CREATE TABLE IF NOT EXISTS config (code TEXT, key TEXT, value TEXT, PRIMARY KEY(code, key))");
    db.run("CREATE TABLE IF NOT EXISTS tournaments_state (code TEXT PRIMARY KEY, data TEXT, updated_at INTEGER)");
});

function loadAllData() {
    db.all("SELECT code, id, data FROM matches", (err, rows) => {
        if (rows) rows.forEach(r => {
            try {
                const t = getT(r.code);
                t.allMatches[r.id] = JSON.parse(r.data);
            } catch (e) {}
        });
        console.log("✅ 历史比赛记录已恢复");
    });
    db.all("SELECT code, unit, data FROM registrations", (err, rows) => {
        if (rows) rows.forEach(r => {
            try {
                const t = getT(r.code);
                t.registrations[r.unit] = JSON.parse(r.data);
            } catch (e) {}
        });
        console.log("✅ 报名数据已恢复");
    });
    db.all("SELECT code, key, value FROM config", (err, rows) => {
        if (rows) rows.forEach(r => {
            try {
                const t = getT(r.code);
                const val = JSON.parse(r.value);
                if (r.key === 'courtQueues') t.courtQueues = val;
                if (r.key === 'maxCourts') t.maxCourts = val;
                if (r.key === 'globalTournamentName') t.globalTournamentName = val;
                if (r.key === 'availableGroups') t.availableGroups = val;
                if (r.key === 'tieBlindBuffers') t.tieBlindBuffers = val;
                if (r.key === 'revealedTieData') t.revealedTieData = val;
                if (r.key === 'registrationDeadline') t.registrationDeadline = val;
            } catch (e) {}
        });
        console.log("✅ 赛事系统配置已恢复");
    });
    db.all("SELECT code, data FROM tournaments_state", (err, rows) => {
        if (rows) rows.forEach(r => {
            try {
                const t = getT(r.code);
                t.tournamentsState = JSON.parse(r.data);
            } catch (e) {}
        });
        console.log("✅ 管理端赛程存档已恢复");
    });
}

setTimeout(loadAllData, 300);

// --- 通用辅助函数 ---
function isTeamMatch(match) {
    if (!match) return false;
    return !!(
        match.isTeamMatch === true ||
        match.isTeamMatch === 'true' ||
        match.isTeamEvent ||
        (match.matchType && String(match.matchType).includes('团体')) ||
        (match.title && String(match.title).includes('团体')) ||
        (match.sportType && (String(match.sportType).includes('团体') || String(match.sportType).includes('team')))
    );
}

function onDbErr(action) {
    return (err) => { if (err) console.error(`❌ 数据库操作失败 [${action}]:`, err.message); };
}

// 解析带中国时区兜底的截止时间，避免 Docker 容器 UTC 时区导致提前 8 小时锁死
function parseDeadlineTimestamp(dtStr) {
    if (!dtStr) return null;
    const raw = String(dtStr).trim();
    if (!raw) return null;
    if (/[Z+-]\d{2}:?\d{2}$/.test(raw)) {
        const ts = Date.parse(raw);
        return Number.isNaN(ts) ? null : ts;
    }
    const normalized = raw.length === 16 ? `${raw}:00+08:00` : `${raw}+08:00`;
    const ts = Date.parse(normalized);
    return Number.isNaN(ts) ? Date.parse(raw) : ts;
}

// --- 防抖写库队列：降低高频打分时的 SQLite 写锁竞争 ---
const pendingMatchSaves = new Map();
const pendingConfigSaves = new Map();

function saveConfig(code, key, value) {
    db.run("INSERT OR REPLACE INTO config (code, key, value) VALUES (?, ?, ?)", [code, key, JSON.stringify(value)], onDbErr("saveConfig"));
}

function queueSaveConfig(code, key, value, delayMs = 800) {
    const k = `${code}::${key}`;
    if (pendingConfigSaves.has(k)) clearTimeout(pendingConfigSaves.get(k));
    pendingConfigSaves.set(k, setTimeout(() => {
        pendingConfigSaves.delete(k);
        saveConfig(code, key, value);
    }, delayMs));
}

function saveMatch(code, id) {
    const t = getT(code);
    if (t.allMatches[id]) {
        db.run("INSERT OR REPLACE INTO matches (code, id, data) VALUES (?, ?, ?)", [code, id, JSON.stringify(t.allMatches[id])], onDbErr("saveMatch"));
    }
}

function queueSaveMatch(code, id, delayMs = 800) {
    const k = `${code}::${id}`;
    if (pendingMatchSaves.has(k)) clearTimeout(pendingMatchSaves.get(k));
    pendingMatchSaves.set(k, setTimeout(() => {
        pendingMatchSaves.delete(k);
        saveMatch(code, id);
    }, delayMs));
}

function deleteMatch(code, id) {
    db.run("DELETE FROM matches WHERE code = ? AND id = ?", [code, id], onDbErr("deleteMatch"));
}

function saveRegistration(code, unit) {
    const t = getT(code);
    if (t.registrations[unit]) {
        db.run("INSERT OR REPLACE INTO registrations (code, unit, data) VALUES (?, ?, ?)", [code, unit, JSON.stringify(t.registrations[unit])], onDbErr("saveRegistration"));
    }
}

function deleteRegistration(code, unit) {
    db.run("DELETE FROM registrations WHERE code = ? AND unit = ?", [code, unit], onDbErr("deleteRegistration"));
}

function saveTournamentsState(code, stateObj) {
    const t = getT(code);
    t.tournamentsState = stateObj;
    db.run(
        "INSERT OR REPLACE INTO tournaments_state (code, data, updated_at) VALUES (?, ?, ?)",
        [code, JSON.stringify(stateObj), Date.now()],
        onDbErr("saveTournamentsState")
    );
}

// --- 轻量级大屏载荷裁剪：彻底剔除 scoresheetHtml / pointLog 等大字段 ---
function toLightweightScoreboardMatch(m) {
    const slimSubs = Array.isArray(m.subMatches)
        ? m.subMatches.map(sm => ({
            name: sm.name,
            p1: sm.p1,
            p2: sm.p2,
            score: sm.score,
            p1Sets: sm.p1Sets || 0,
            p2Sets: sm.p2Sets || 0,
            status: sm.status
        }))
        : [];
    return {
        id: m.id,
        court: m.court,
        p1: m.p1,
        p2: m.p2,
        matchType: m.matchType,
        sportType: m.sportType,
        startTime: m.startTime,
        status: m.status,
        p1Score: m.p1Score || 0,
        p2Score: m.p2Score || 0,
        p1Sets: m.p1Sets || 0,
        p2Sets: m.p2Sets || 0,
        setScore: m.setScore || "0:0",
        setHistory: m.setHistory || m.details || "",
        isSwapped: !!m.isSwapped,
        isTeamMatch: isTeamMatch(m),
        finishTime: m.finishTime || 0,
        teamOrder: m.teamOrder || [],
        subMatches: slimSubs
    };
}

// 广播看板更新（150ms 合并防抖，防并发计分风暴）
const pendingBoardBroadcasts = new Map();
function sendScoreboardUpdate(code, immediate = false) {
    const emitNow = () => {
        pendingBoardBroadcasts.delete(code);
        const t = getT(code);
        const matches = Object.values(t.allMatches);
        const allFinished = matches
            .filter(m => m.status === 'finished')
            .sort((a, b) => (b.finishTime || 0) - (a.finishTime || 0));
        const otherMatches = matches
            .filter(m => m.status !== 'finished')
            .sort((a, b) => (a.startTime || "").localeCompare(b.startTime || "") || parseInt(a.court, 10) - parseInt(b.court, 10));
        const displayList = [...allFinished, ...otherMatches].map(toLightweightScoreboardMatch);
        io.to(code).emit('scoreboard_data', displayList);
    };

    if (immediate) {
        if (pendingBoardBroadcasts.has(code)) clearTimeout(pendingBoardBroadcasts.get(code));
        emitNow();
        return;
    }
    if (pendingBoardBroadcasts.has(code)) return;
    pendingBoardBroadcasts.set(code, setTimeout(emitNow, 150));
}

function getPlayerNameFromFull(item) {
    if (!item) return "待定";
    if (Array.isArray(item)) {
        return item.map(p => String(p).split(/[\(（]/)[0].trim()).filter(p => p).join('/');
    }
    return String(item).split(/[\(（]/)[0].trim();
}

function getFinishedResultsPayload(t) {
    return Object.values(t.allMatches)
        .filter(m => m.status === 'finished')
        .map(m => ({
            id: m.id,
            court: m.court,
            setScore1: isTeamMatch(m) ? (m.p1Score || 0) : (m.p1Sets || 0),
            setScore2: isTeamMatch(m) ? (m.p2Score || 0) : (m.p2Sets || 0),
            details: m.details || m.setHistory || "",
            isTeamEventEnd: isTeamMatch(m)
        }));
}

io.on('connection', (socket) => {
    console.log('新连接:', socket.id);

    socket.on('join_tournament', (code) => {
        if (!code) return;
        socket.join(code);
        socket.tournamentCode = code;
        const t = getT(code);
        socket.emit('update_config', { maxCourts: t.maxCourts });
        socket.emit('update_tournament_name', t.globalTournamentName);
        socket.emit('groups_config', t.availableGroups);
        socket.emit('registration_deadline_changed', t.registrationDeadline);
        socket.emit('all_registrations_data', t.registrations);
        // 同步当前锁定的场次，便于管理端刷新后恢复执裁雷达
        Object.keys(t.activeMatches).forEach(matchId => {
            socket.emit('match_occupied', { matchId, locked: true });
        });
    });

    // --- 管理端赛程云端备份与离线补写同步 ---
    socket.on('save_tournaments_state', (stateObj) => {
        const code = socket.tournamentCode;
        if (!code || !stateObj || typeof stateObj !== 'object') return;
        saveTournamentsState(code, stateObj);
    });

    socket.on('get_tournaments_state', () => {
        const code = socket.tournamentCode;
        if (!code) return;
        const t = getT(code);
        socket.emit('tournaments_state_data', {
            tournamentsState: t.tournamentsState || null,
            finishedResults: getFinishedResultsPayload(t)
        });
    });

    socket.on('request_finished_sync', () => {
        const code = socket.tournamentCode;
        if (!code) return;
        const t = getT(code);
        socket.emit('sync_finished_results', getFinishedResultsPayload(t));
    });

    // --- A. 领队报名模块 ---
    socket.on('reg_login', (data) => {
        const code = socket.tournamentCode;
        if (!code) return;
        const t = getT(code);
        const unit = String(data.unit || '').trim();
        const pass = String(data.pass || '').trim();
        if (!unit || !pass) {
            return socket.emit('reg_login_res', { success: false, message: "请输入单位名称和密码" });
        }
        const defaultPass = "123456";
        let isNewUnit = false;
        if (!t.registrations[unit]) {
            t.registrations[unit] = { password: defaultPass, athletes: [], group: t.availableGroups[0] || "初中组" };
            saveRegistration(code, unit);
            isNewUnit = true;
        }
        if (t.registrations[unit].password === pass) {
            socket.emit('reg_login_res', {
                success: true,
                unit,
                pass,
                isNewUnit,
                tournamentName: t.globalTournamentName,
                data: t.registrations[unit]
            });
        } else {
            socket.emit('reg_login_res', { success: false, message: "密码错误！若忘记密码请联系赛事管理员重置。" });
        }
    });

    socket.on('reg_save', (data) => {
        const code = socket.tournamentCode;
        if (!code) return;
        const t = getT(code);
        if (t.registrationDeadline) {
            const deadlineTs = parseDeadlineTimestamp(t.registrationDeadline);
            if (deadlineTs && Date.now() > deadlineTs) {
                return socket.emit('reg_save_res', {
                    success: false,
                    message: `❌ 远程报名已于 ${t.registrationDeadline.replace('T', ' ')} 正式截止，系统已锁定，无法修改！`
                });
            }
        }
        const { unit, authPass, newPass, group, athletes, leaderName, leaderPhone, coachName, coachPhone, coachName2, coachPhone2 } = data;
        if (t.registrations[unit] && t.registrations[unit].password === authPass) {
            t.registrations[unit].password = newPass;
            t.registrations[unit].group = group;
            t.registrations[unit].athletes = Array.isArray(athletes) ? athletes : [];
            t.registrations[unit].leaderName = leaderName || "";
            t.registrations[unit].leaderPhone = leaderPhone || "";
            t.registrations[unit].coachName = coachName || "";
            t.registrations[unit].coachPhone = coachPhone || "";
            t.registrations[unit].coachName2 = coachName2 || "";
            t.registrations[unit].coachPhone2 = coachPhone2 || "";
            t.registrations[unit].updatedAt = Date.now();

            saveRegistration(code, unit);
            socket.emit('reg_save_res', { success: true });
            io.to(code).emit('all_registrations_data', t.registrations);
        } else {
            socket.emit('reg_save_res', { success: false, message: "身份验证失败，请重新登录" });
        }
    });

    socket.on('get_all_registrations', () => {
        const code = socket.tournamentCode;
        if (!code) return;
        const t = getT(code);
        socket.emit('all_registrations_data', t.registrations);
    });

    socket.on('set_tournament_name', (name) => {
        const code = socket.tournamentCode;
        if (!code) return;
        const t = getT(code);
        t.globalTournamentName = name;
        saveConfig(code, 'globalTournamentName', name);
        io.to(code).emit('tournament_name_changed', name);
        io.to(code).emit('update_tournament_name', name);
    });

    socket.on('get_tournament_name', () => {
        const code = socket.tournamentCode;
        if (!code) return;
        const t = getT(code);
        socket.emit('send_tournament_name', t.globalTournamentName);
    });

    socket.on('set_registration_deadline', (dateTimeStr) => {
        const code = socket.tournamentCode;
        if (!code) return;
        const t = getT(code);
        t.registrationDeadline = dateTimeStr;
        saveConfig(code, 'registrationDeadline', dateTimeStr);
        io.to(code).emit('registration_deadline_changed', dateTimeStr);
    });

    socket.on('get_registration_deadline', () => {
        const code = socket.tournamentCode;
        if (!code) return;
        const t = getT(code);
        socket.emit('send_registration_deadline', t.registrationDeadline);
    });

    socket.on('unlock_match', (matchId) => {
        const code = socket.tournamentCode;
        if (!code || !matchId) return;
        const t = getT(code);
        if (t.activeMatches[matchId]) {
            delete t.activeMatches[matchId];
        }
        io.to(code).emit('match_occupied', { matchId: matchId, locked: false });
    });

    // --- B. 管理端配置模块 ---
    // 【高危修复】更新组别配置时严禁清空已报名数据！
    socket.on('set_groups', (groups) => {
        const code = socket.tournamentCode;
        if (!code || !Array.isArray(groups)) return;
        const t = getT(code);
        t.availableGroups = groups;
        saveConfig(code, 'availableGroups', t.availableGroups);
        io.to(code).emit('groups_config', t.availableGroups);
    });

    // 如管理员确实需要清空报名数据，必须调用独立显式事件
    socket.on('admin_clear_all_registrations', () => {
        const code = socket.tournamentCode;
        if (!code) return;
        const t = getT(code);
        t.registrations = {};
        db.run("DELETE FROM registrations WHERE code = ?", [code], onDbErr("clearRegistrations"));
        io.to(code).emit('all_registrations_data', t.registrations);
    });

    socket.on('admin_delete_athlete', (data) => {
        const code = socket.tournamentCode;
        if (!code || !data) return;
        const t = getT(code);
        const { unit, name, athleteId, index } = data;
        if (t.registrations[unit] && Array.isArray(t.registrations[unit].athletes)) {
            const list = t.registrations[unit].athletes;
            if (athleteId) {
                t.registrations[unit].athletes = list.filter(a => a.uid !== athleteId);
            } else if (typeof index === 'number' && index >= 0 && index < list.length) {
                list.splice(index, 1);
            } else {
                // 仅删除第一个同名项，防止误删同单位重名运动员
                const idx = list.findIndex(a => a.name === name);
                if (idx !== -1) list.splice(idx, 1);
            }
            saveRegistration(code, unit);
            io.to(code).emit('all_registrations_data', t.registrations);
        }
    });

    socket.on('admin_delete_unit', (data) => {
        const code = socket.tournamentCode;
        if (!code || !data) return;
        const t = getT(code);
        const { unit } = data;
        if (t.registrations[unit]) {
            delete t.registrations[unit];
            deleteRegistration(code, unit);
            io.to(code).emit('all_registrations_data', t.registrations);
        }
    });

    socket.on('admin_reset_unit_password', (data) => {
        const code = socket.tournamentCode;
        if (!code || !data) return;
        const t = getT(code);
        const { unit } = data;
        if (t.registrations[unit]) {
            t.registrations[unit].password = "123456";
            saveRegistration(code, unit);
            socket.emit('admin_notice', { success: true, message: `已将「${unit}」密码重置为 123456` });
        }
    });

    socket.on('update_max_courts', (num) => {
        const code = socket.tournamentCode;
        if (!code) return;
        const t = getT(code);
        t.maxCourts = num;
        saveConfig(code, 'maxCourts', num);
        io.to(code).emit('update_config', { maxCourts: t.maxCourts });
    });

    socket.on('submit_full_tie_lineup', (data) => {
        const code = socket.tournamentCode;
        if (!code) return;
        const t = getT(code);
        const { matchId, side, fullLineup } = data;
        const match = t.allMatches[matchId];
        if (!match) return;

        if (!t.tieBlindBuffers[matchId]) t.tieBlindBuffers[matchId] = { p1: null, p2: null };
        if (side === 1) t.tieBlindBuffers[matchId].p1 = fullLineup;
        if (side === 2) t.tieBlindBuffers[matchId].p2 = fullLineup;
        saveConfig(code, 'tieBlindBuffers', t.tieBlindBuffers);

        match.p1Submitted = !!t.tieBlindBuffers[matchId].p1;
        match.p2Submitted = !!t.tieBlindBuffers[matchId].p2;

        const q = t.courtQueues[match.court] || [];
        const qMatch = q.find(m => m.id === matchId);
        if (qMatch) {
            qMatch.p1Submitted = match.p1Submitted;
            qMatch.p2Submitted = match.p2Submitted;
        }

        io.to(code).emit('tie_lineup_submitted_status', { matchId, side });

        if (t.tieBlindBuffers[matchId].p1 && t.tieBlindBuffers[matchId].p2) {
            const revealPayload = { matchId, p1Full: t.tieBlindBuffers[matchId].p1, p2Full: t.tieBlindBuffers[matchId].p2 };
            match.tieRevealed = true;
            match.p1Full = revealPayload.p1Full;
            match.p2Full = revealPayload.p2Full;
            if (qMatch) {
                qMatch.tieRevealed = true;
                qMatch.p1Full = revealPayload.p1Full;
                qMatch.p2Full = revealPayload.p2Full;
            }
            if (!match.subMatches || match.subMatches.length === 0) {
                const orders = (match.teamOrder && match.teamOrder.length > 0) ? match.teamOrder : ["第一场", "第二场", "第三场"];
                match.subMatches = orders.map((name, idx) => ({
                    name, p1: "待定", p2: "待定", score: "0:0", p1Sets: 0, p2Sets: 0, status: idx === 0 ? "playing" : "waiting"
                }));
            }
            match.subMatches.forEach((sm, idx) => {
                if (match.p1Full && match.p1Full[idx]) sm.p1 = getPlayerNameFromFull(match.p1Full[idx]);
                if (match.p2Full && match.p2Full[idx]) sm.p2 = getPlayerNameFromFull(match.p2Full[idx]);
            });
            t.revealedTieData[matchId] = revealPayload;
            saveConfig(code, 'revealedTieData', t.revealedTieData);
            io.to(code).emit('tie_lineups_revealed', revealPayload);
        }

        saveMatch(code, matchId);
        saveConfig(code, 'courtQueues', t.courtQueues);
        io.to(`${code}_court_room_${match.court}`).emit(`court_${match.court}_match`, t.courtQueues[match.court]);
        sendScoreboardUpdate(code, true);
    });

    // ==================== 自动模式团体赛：逐场盲填隐藏锁定与揭晓 ====================
    function syncAutoTeamQueue(code, t, matchId, match) {
        const q = t.courtQueues[match.court] || [];
        const qMatch = q.find(m => String(m.id) === String(matchId));
        if (qMatch) {
            qMatch.subMatches = match.subMatches;
            qMatch.p1Score = match.p1Score;
            qMatch.p2Score = match.p2Score;
            qMatch.pendingSub = match.pendingSub;
            qMatch.tieFormat = match.tieFormat || 0;
        }
        saveMatch(code, matchId);
        saveConfig(code, 'courtQueues', t.courtQueues);
        io.to(`${code}_court_room_${match.court}`).emit(`court_${match.court}_match`, t.courtQueues[match.court]);
    }

    socket.on('set_auto_submatch_event', (data) => {
        const code = socket.tournamentCode;
        if (!code || !data || !data.matchId) return;
        const t = getT(code);
        const match = t.allMatches[data.matchId];
        if (!match) return;
        const subIdx = (match.subMatches || []).length;
        if (t.tieBlindBuffers[data.matchId] && t.tieBlindBuffers[data.matchId][subIdx]) {
            delete t.tieBlindBuffers[data.matchId][subIdx];
            saveConfig(code, 'tieBlindBuffers', t.tieBlindBuffers);
        }
        match.pendingSub = { event: data.event || '男单', p1Locked: false, p2Locked: false };
        syncAutoTeamQueue(code, t, data.matchId, match);
        io.to(code).emit('auto_submatch_blind_status', { matchId: data.matchId, subIdx, pendingSub: match.pendingSub });
    });

    socket.on('submit_auto_submatch_blind_lineup', (data) => {
        const code = socket.tournamentCode;
        if (!code || !data || !data.matchId) return;
        const t = getT(code);
        const { matchId, subIdx, event, side, players } = data;
        const match = t.allMatches[matchId];
        if (!match) return;
        if (!t.tieBlindBuffers[matchId]) t.tieBlindBuffers[matchId] = {};
        const key = String(subIdx);
        if (!t.tieBlindBuffers[matchId][key]) t.tieBlindBuffers[matchId][key] = { event: event || '男单', p1: null, p2: null };
        t.tieBlindBuffers[matchId][key].event = event || t.tieBlindBuffers[matchId][key].event || '男单';
        if (side === 1) t.tieBlindBuffers[matchId][key].p1 = Array.isArray(players) ? players : [String(players || '')];
        if (side === 2) t.tieBlindBuffers[matchId][key].p2 = Array.isArray(players) ? players : [String(players || '')];
        saveConfig(code, 'tieBlindBuffers', t.tieBlindBuffers);

        match.pendingSub = {
            event: t.tieBlindBuffers[matchId][key].event,
            p1Locked: !!t.tieBlindBuffers[matchId][key].p1,
            p2Locked: !!t.tieBlindBuffers[matchId][key].p2
        };
        syncAutoTeamQueue(code, t, matchId, match);
        io.to(code).emit('auto_submatch_blind_status', { matchId, subIdx, pendingSub: match.pendingSub });
    });

    socket.on('reset_auto_submatch_lineup', (data) => {
        const code = socket.tournamentCode;
        if (!code || !data || !data.matchId) return;
        const t = getT(code);
        const { matchId, subIdx } = data;
        const match = t.allMatches[matchId];
        if (!match) return;
        if (t.tieBlindBuffers[matchId]) {
            delete t.tieBlindBuffers[matchId][String(subIdx)];
            saveConfig(code, 'tieBlindBuffers', t.tieBlindBuffers);
        }
        const ev = (match.pendingSub && match.pendingSub.event) ? match.pendingSub.event : '男单';
        match.pendingSub = { event: ev, p1Locked: false, p2Locked: false };
        syncAutoTeamQueue(code, t, matchId, match);
        io.to(code).emit('auto_submatch_blind_status', { matchId, subIdx, pendingSub: match.pendingSub });
    });

    socket.on('reveal_auto_submatch', (data) => {
        const code = socket.tournamentCode;
        if (!code || !data || !data.matchId) return;
        const t = getT(code);
        const { matchId, subIdx } = data;
        const match = t.allMatches[matchId];
        if (!match) return;
        const buf = t.tieBlindBuffers[matchId] && t.tieBlindBuffers[matchId][String(subIdx)];
        if (!buf || !buf.p1 || !buf.p2) return;

        if (!Array.isArray(match.subMatches)) match.subMatches = [];
        const p1Players = Array.isArray(buf.p1) ? buf.p1 : [String(buf.p1)];
        const p2Players = Array.isArray(buf.p2) ? buf.p2 : [String(buf.p2)];
        const subObj = {
            name: buf.event || '男单',
            p1: p1Players.join(' / '),
            p2: p2Players.join(' / '),
            p1Players,
            p2Players,
            score: '0:0',
            p1Sets: 0,
            p2Sets: 0,
            details: '',
            status: 'playing',
            revealed: true
        };
        match.subMatches[subIdx] = subObj;
        match.status = 'playing';
        match.pendingSub = { event: '男单', p1Locked: false, p2Locked: false };
        delete t.tieBlindBuffers[matchId][String(subIdx)];
        saveConfig(code, 'tieBlindBuffers', t.tieBlindBuffers);

        syncAutoTeamQueue(code, t, matchId, match);
        io.to(code).emit('auto_submatch_revealed', { matchId, subIdx, subMatch: subObj, subMatches: match.subMatches });
        sendScoreboardUpdate(code, true);
    });

    socket.on('push_match', (data) => {
        const code = socket.tournamentCode;
        if (!code || !data || !data.id) return;
        const t = getT(code);
        const courtNum = data.court;
        if (!t.courtQueues[courtNum]) t.courtQueues[courtNum] = [];
        const isTeam = data.isTeamMatch === true ||
            data.isTeamMatch === 'true' ||
            data.isTeamEvent ||
            (data.title && data.title.includes("团体")) ||
            (data.sportType && (data.sportType.includes("团体") || data.sportType.includes("team")));

        const existing = t.allMatches[data.id];
        // 【高危修复】如果该场次已经完赛或正在执裁中，绝不覆盖其分数与状态
        if (!existing) {
            t.allMatches[data.id] = {
                id: data.id, court: data.court, p1: data.p1, p2: data.p2,
                matchType: data.title, sportType: data.sportType, startTime: data.time || "00:00",
                status: 'waiting',
                format: parseInt(data.format, 10) || 3,
                pointSystem: parseInt(data.pointSystem, 10) || 21,
                goldenPoint: !!data.goldenPoint,
                p1Score: 0, p2Score: 0, p1Sets: 0, p2Sets: 0, setScore: "0:0",
                tieFormat: parseInt(data.tieFormat, 10) || 0,
                teamOrder: [], isTeamMatch: isTeam, subMatches: data.subMatches || [],
                pendingSub: isTeam ? { event: '男单', p1Locked: false, p2Locked: false } : null,
                p1Submitted: false, p2Submitted: false, tieRevealed: false, p1Full: null, p2Full: null
            };
        } else if (existing.status === 'waiting') {
            existing.court = data.court;
            existing.p1 = data.p1;
            existing.p2 = data.p2;
            if (data.time) existing.startTime = data.time;
            existing.sportType = data.sportType;
            existing.matchType = data.title;
            if (data.format !== undefined) existing.format = parseInt(data.format, 10) || 3;
            if (data.pointSystem !== undefined) existing.pointSystem = parseInt(data.pointSystem, 10) || 21;
            if (data.goldenPoint !== undefined) existing.goldenPoint = !!data.goldenPoint;
            existing.isTeamMatch = isTeam;
            if (data.tieFormat !== undefined) existing.tieFormat = parseInt(data.tieFormat, 10) || 0;
            if (isTeam && !existing.pendingSub) {
                existing.pendingSub = { event: '男单', p1Locked: false, p2Locked: false };
            }
        }

        const match = t.allMatches[data.id];
        const isAlreadyFinished = match.status === 'finished';
        const idx = t.courtQueues[courtNum].findIndex(m => String(m.id) === String(data.id));

        const mData = {
            ...data,
            format: match.format || parseInt(data.format, 10) || 3,
            pointSystem: match.pointSystem || parseInt(data.pointSystem, 10) || 21,
            goldenPoint: match.goldenPoint !== undefined ? !!match.goldenPoint : !!data.goldenPoint,
            isFinished: isAlreadyFinished,
            finalScore: match.setScore || "",
            details: match.details || match.setHistory || "",
            subMatches: match.subMatches,
            tieFormat: match.tieFormat || 0,
            pendingSub: match.pendingSub || null,
            isTeamMatch: isTeam,
            sportType: match.sportType
        };
        if (idx !== -1) t.courtQueues[courtNum][idx] = mData;
        else t.courtQueues[courtNum].push(mData);

        saveMatch(code, data.id);
        queueSaveConfig(code, 'courtQueues', t.courtQueues);
        io.to(`${code}_court_room_${courtNum}`).emit(`court_${courtNum}_match`, t.courtQueues[courtNum]);
        sendScoreboardUpdate(code);
    });

    // 【高危修复】默认只清理未开赛(waiting)场次，绝不误删正在执裁或已完赛的记录与计分表
    socket.on('clear_court_queues', (payload) => {
        const code = socket.tournamentCode;
        if (!code) return;
        const t = getT(code);
        let courtNum = 'all';
        let mode = 'waiting_only'; // 默认安全模式
        if (typeof payload === 'object' && payload !== null) {
            courtNum = payload.court || 'all';
            mode = payload.mode || 'waiting_only';
        } else {
            courtNum = payload || 'all';
        }

        if (mode === 'force_all') {
            if (courtNum === 'all') {
                t.courtQueues = {};
                t.allMatches = {};
                t.activeMatches = {};
                db.run("DELETE FROM matches WHERE code = ?", [code], onDbErr("clearMatches"));
            } else {
                t.courtQueues[courtNum] = [];
                for (let id in t.allMatches) {
                    if (t.allMatches[id].court == courtNum) {
                        delete t.allMatches[id];
                        delete t.activeMatches[id];
                        deleteMatch(code, id);
                    }
                }
            }
        } else {
            // 安全增量清理：保留所有 playing 和 finished 的比赛
            const targetCourts = courtNum === 'all' ? Object.keys(t.courtQueues) : [String(courtNum)];
            targetCourts.forEach(c => {
                t.courtQueues[c] = (t.courtQueues[c] || []).filter(item => {
                    const real = t.allMatches[item.id];
                    return real && (real.status === 'playing' || real.status === 'finished');
                });
            });
            for (let id in t.allMatches) {
                const m = t.allMatches[id];
                const matchCourt = courtNum === 'all' || String(m.court) === String(courtNum);
                if (matchCourt && m.status === 'waiting') {
                    delete t.allMatches[id];
                    deleteMatch(code, id);
                }
            }
        }

        saveConfig(code, 'courtQueues', t.courtQueues);
        io.to(code).emit('court_queues_cleared', courtNum);
        sendScoreboardUpdate(code, true);
    });

    socket.on('join_court', (c) => {
        const code = socket.tournamentCode;
        if (!code) return;
        const t = getT(code);
        socket.join(`${code}_court_room_${c}`);

        const items = (t.courtQueues[c] || []).map(m => {
            const realMatch = t.allMatches[m.id];
            if (realMatch) {
                return {
                    ...m,
                    isFinished: realMatch.status === 'finished',
                    finalScore: realMatch.setScore || "",
                    details: realMatch.details || realMatch.setHistory || "",
                    p1Score: realMatch.p1Score,
                    p2Score: realMatch.p2Score,
                    p1Sets: realMatch.p1Sets,
                    p2Sets: realMatch.p2Sets,
                    pendingSub: realMatch.pendingSub || null,
                    subMatches: realMatch.subMatches || []
                };
            }
            return m;
        });

        socket.emit(`court_${c}_match`, items);
        const m = Object.values(t.allMatches).find(x => x.court == c && x.status === 'playing');
        if (m && t.revealedTieData[m.id]) socket.emit('tie_lineups_revealed', t.revealedTieData[m.id]);
    });

    socket.on('lock_match', (payload) => {
        let code = socket.tournamentCode;
        if (!code && payload && typeof payload === 'object' && payload.code) {
            code = String(payload.code).trim();
            if (code) {
                socket.tournamentCode = code;
                socket.join(code);
            }
        }
        if (!code) {
            socket.emit('lock_status', { success: false, message: '未加入赛事房间，请重新输入比赛代码后再开始比赛！' });
            return;
        }
        const t = getT(code);
        const matchId = typeof payload === 'string' ? payload : payload.matchId;
        const subMatchIndex = typeof payload === 'string' ? undefined : payload.subMatchIndex;

        if (t.activeMatches[matchId] && t.activeMatches[matchId] !== socket.id) {
            socket.emit('lock_status', { success: false, message: "该场比赛已被其他裁判锁定！" });
        } else {
            const match = t.allMatches[matchId];
            if (match && match.status === 'finished') {
                socket.emit('lock_status', {
                    success: true, ...match, matchData: match,
                    frozenScore: { s1: match.p1Score, s2: match.p2Score, p1Sets: match.p1Sets, p2Sets: match.p2Sets, isSwapped: match.isSwapped || false, subMatches: match.subMatches || [] }
                });
                return;
            }

            t.activeMatches[matchId] = socket.id;
            if (match) {
                if (match.status === 'waiting') match.status = 'playing';
                saveMatch(code, matchId);
                const isTeam = isTeamMatch(match);
                let currentS1 = 0, currentS2 = 0, currentP1Sets = 0, currentP2Sets = 0;
                let activeSubIndex = 0;

                if (isTeam && match.subMatches && match.subMatches.length > 0) {
                    let tP1 = 0, tP2 = 0;
                    match.subMatches.forEach(sm => {
                        if (sm.status === 'finished') {
                            if (sm.p1Sets > sm.p2Sets) tP1++;
                            else if (sm.p2Sets > sm.p1Sets) tP2++;
                        }
                    });
                    match.p1Score = tP1;
                    match.p2Score = tP2;

                    if (subMatchIndex !== undefined && match.subMatches[subMatchIndex]) {
                        activeSubIndex = parseInt(subMatchIndex, 10);
                    } else {
                        activeSubIndex = match.subMatches.findIndex(sm => sm.status === 'playing');
                        if (activeSubIndex === -1) activeSubIndex = match.subMatches.findIndex(sm => sm.status === 'waiting');
                        if (activeSubIndex === -1) activeSubIndex = 0;
                    }
                    if (match.subMatches[activeSubIndex] && match.subMatches[activeSubIndex].status === 'waiting') {
                        match.subMatches[activeSubIndex].status = 'playing';
                    }
                    const activeSub = match.subMatches[activeSubIndex];
                    if (activeSub) {
                        const pts = (activeSub.score || "0:0").split(':').map(Number);
                        currentS1 = pts[0] || 0;
                        currentS2 = pts[1] || 0;
                        currentP1Sets = activeSub.p1Sets || 0;
                        currentP2Sets = activeSub.p2Sets || 0;
                    }
                } else {
                    currentS1 = match.p1Score || 0;
                    currentS2 = match.p2Score || 0;
                    currentP1Sets = match.p1Sets || 0;
                    currentP2Sets = match.p2Sets || 0;
                }

                socket.emit('lock_status', {
                    success: true, ...match, matchData: match, activeSubIndex,
                    frozenScore: { s1: currentS1, s2: currentS2, p1Sets: currentP1Sets, p2Sets: currentP2Sets, teamP1Score: match.p1Score || 0, teamP2Score: match.p2Score || 0, isSwapped: match.isSwapped || false, subMatches: match.subMatches || [], currentSubIndex: activeSubIndex }
                });
            } else {
                socket.emit('lock_status', { success: true });
            }
            socket.broadcast.to(code).emit('match_occupied', { matchId, locked: true, subMatchIndex });
            sendScoreboardUpdate(code, true);
        }
    });

    socket.on('update_score', (data) => {
        const code = socket.tournamentCode;
        if (!code || !data || !data.id) return;
        const t = getT(code);
        io.to(code).emit('score_to_manager', { id: data.id, s1: data.s1, s2: data.s2 });
        if (t.allMatches[data.id]) {
            const match = t.allMatches[data.id];
            const isTeam = isTeamMatch(match);

            if (isTeam) {
                match.isTeamMatch = true;
                if (data.subMatchIndex !== undefined && data.subMatchScore !== undefined) {
                    const sIdx = parseInt(data.subMatchIndex, 10);
                    if (match.subMatches && match.subMatches[sIdx]) {
                        match.subMatches[sIdx].score = data.subMatchScore;
                        match.subMatches[sIdx].status = 'finished';
                        if (data.details) match.subMatches[sIdx].details = data.details;
                        if (data.scoresheetData) match.subMatches[sIdx].scoresheetData = data.scoresheetData;
                        if (data.scoresheetHtml) match.subMatches[sIdx].scoresheetHtml = data.scoresheetHtml;
                        const finalSets = data.subMatchScore.split(':').map(Number);
                        if (finalSets.length === 2) {
                            match.subMatches[sIdx].p1Sets = finalSets[0];
                            match.subMatches[sIdx].p2Sets = finalSets[1];
                        }
                        let tP1 = 0, tP2 = 0;
                        match.subMatches.forEach(sm => {
                            if (sm.status === 'finished') {
                                if (sm.p1Sets > sm.p2Sets) tP1++;
                                else if (sm.p2Sets > sm.p1Sets) tP2++;
                            }
                        });
                        match.p1Score = tP1;
                        match.p2Score = tP2;

                        if (t.courtQueues[match.court]) {
                            const qMatch = t.courtQueues[match.court].find(m => String(m.id) === String(data.id));
                            if (qMatch) {
                                qMatch.subMatches = match.subMatches;
                                qMatch.p1Score = match.p1Score;
                                qMatch.p2Score = match.p2Score;
                            }
                            io.to(`${code}_court_room_${match.court}`).emit(`court_${match.court}_match`, t.courtQueues[match.court]);
                        }
                        saveMatch(code, data.id);
                        saveConfig(code, 'courtQueues', t.courtQueues);
                        sendScoreboardUpdate(code, true);
                        return;
                    }
                } else if (data.s1 !== undefined && data.s2 !== undefined) {
                    let targetSub = (data.subMatchIndex !== undefined && match.subMatches)
                        ? match.subMatches[parseInt(data.subMatchIndex, 10)]
                        : (match.subMatches || []).find(sm => sm.status === 'playing');
                    if (!targetSub && match.subMatches) targetSub = match.subMatches[0];
                    if (targetSub && targetSub.status !== 'finished') {
                        targetSub.score = `${data.s1}:${data.s2}`;
                        targetSub.p1Sets = data.p1Sets || 0;
                        targetSub.p2Sets = data.p2Sets || 0;
                    }
                }
            } else {
                match.p1Score = data.s1;
                match.p2Score = data.s2;
                if (data.p1Sets !== undefined) match.p1Sets = data.p1Sets;
                if (data.p2Sets !== undefined) match.p2Sets = data.p2Sets;
            }

            match.isSwapped = data.isSwapped || false;
            queueSaveMatch(code, data.id);
            sendScoreboardUpdate(code);
        }
    });

    socket.on('finish_match', (data) => {
        const code = socket.tournamentCode;
        if (!code || !data || !data.id) return;
        const t = getT(code);
        const courtNum = data.court;
        if (t.allMatches[data.id]) {
            const match = t.allMatches[data.id];
            const isTeam = isTeamMatch(match);

            if (isTeam) {
                if (data.isTeamEventEnd) {
                    match.status = 'finished';
                    match.finishTime = Date.now();
                    match.p1Score = data.setScore1;
                    match.p2Score = data.setScore2;
                    match.setScore = `${data.setScore1}:${data.setScore2}`;
                    match.details = data.details || match.details || "";
                    if (data.scoresheetData) match.scoresheetData = data.scoresheetData;
                    if (data.scoresheetHtml) match.scoresheetHtml = data.scoresheetHtml;
                    delete t.activeMatches[data.id];
                } else {
                    const activeIdx = (match.subMatches || []).findIndex(sm => sm.status === 'playing');
                    if (activeIdx !== -1) {
                        const s1 = data.setScore1 !== undefined ? data.setScore1 : (match.p1Sets || 0);
                        const s2 = data.setScore2 !== undefined ? data.setScore2 : (match.p2Sets || 0);
                        match.subMatches[activeIdx].status = 'finished';
                        match.subMatches[activeIdx].p1Sets = s1;
                        match.subMatches[activeIdx].p2Sets = s2;
                        match.subMatches[activeIdx].score = `${s1}:${s2}`;
                        if (match.subMatches[activeIdx + 1]) match.subMatches[activeIdx + 1].status = 'playing';
                    }
                    let p1Wins = 0, p2Wins = 0;
                    (match.subMatches || []).forEach(sm => {
                        if (sm.status === 'finished') {
                            if (sm.p1Sets > sm.p2Sets) p1Wins++;
                            else if (sm.p2Sets > sm.p1Sets) p2Wins++;
                        }
                    });
                    match.p1Score = p1Wins;
                    match.p2Score = p2Wins;
                    if (match.subMatches && (p1Wins + p2Wins) === match.subMatches.length) {
                        match.status = 'finished';
                        match.finishTime = Date.now();
                        match.setScore = `${p1Wins}:${p2Wins}`;
                        delete t.activeMatches[data.id];
                    } else {
                        match.status = 'playing';
                    }
                }
            } else {
                delete t.activeMatches[data.id];
                match.status = 'finished';
                match.finishTime = Date.now();
                match.setHistory = data.details || "";
                match.details = data.details || "";
                if (data.scoresheetData) match.scoresheetData = data.scoresheetData;
                if (data.scoresheetHtml) match.scoresheetHtml = data.scoresheetHtml;
                match.p1Sets = data.setScore1 !== undefined ? data.setScore1 : data.score1;
                match.p2Sets = data.setScore2 !== undefined ? data.setScore2 : data.score2;
                match.setScore = `${match.p1Sets}:${match.p2Sets}`;
            }
            saveMatch(code, data.id);
        }

        if (t.courtQueues[courtNum]) {
            const qMatch = t.courtQueues[courtNum].find(m => String(m.id) === String(data.id));
            if (qMatch && t.allMatches[data.id]) {
                const m = t.allMatches[data.id];
                qMatch.isFinished = m.status === 'finished';
                qMatch.finalScore = m.setScore;
                qMatch.details = m.details || m.setHistory || "";
                qMatch.hasScoresheet = !!(m.scoresheetData || m.scoresheetHtml);
                qMatch.subMatches = m.subMatches;
            }
            saveConfig(code, 'courtQueues', t.courtQueues);
            io.to(`${code}_court_room_${courtNum}`).emit(`court_${courtNum}_match`, t.courtQueues[courtNum]);
        }

        if (t.allMatches[data.id] && t.allMatches[data.id].status === 'finished') {
            io.to(code).emit('match_occupied', { matchId: data.id, locked: false });
            io.to(code).emit('result_to_manager', data);
        }
        sendScoreboardUpdate(code, true);
    });

    // ==================== 计分表上传与查询 ====================
    socket.on('upload_scoresheet', (data) => {
        const code = socket.tournamentCode;
        if (!code || !data || !data.matchId) return;
        const t = getT(code);
        const match = t.allMatches[data.matchId];
        if (!match) {
            socket.emit('scoresheet_uploaded', { success: false, matchId: data.matchId, message: '未找到对应场次' });
            return;
        }
        const hasSub = data.subIdx !== undefined && data.subIdx !== null && data.subIdx !== -1;
        if (hasSub && Array.isArray(match.subMatches) && match.subMatches[data.subIdx]) {
            const sm = match.subMatches[data.subIdx];
            if (data.details) sm.details = data.details;
            if (data.scoresheetData) sm.scoresheetData = data.scoresheetData;
            if (data.scoresheetHtml) sm.scoresheetHtml = data.scoresheetHtml;
        } else {
            if (data.details) {
                match.details = data.details;
                match.setHistory = data.details;
            }
            if (data.scoresheetData) match.scoresheetData = data.scoresheetData;
            if (data.scoresheetHtml) match.scoresheetHtml = data.scoresheetHtml;
        }
        saveMatch(code, data.matchId);
        if (t.courtQueues[match.court]) {
            const qMatch = t.courtQueues[match.court].find(m => String(m.id) === String(data.matchId));
            if (qMatch) {
                if (match.details) qMatch.details = match.details;
                qMatch.hasScoresheet = !!(match.scoresheetData || match.scoresheetHtml);
                qMatch.subMatches = match.subMatches;
            }
            saveConfig(code, 'courtQueues', t.courtQueues);
            io.to(`${code}_court_room_${match.court}`).emit(`court_${match.court}_match`, t.courtQueues[match.court]);
        }
        socket.emit('scoresheet_uploaded', { success: true, matchId: data.matchId, subIdx: data.subIdx });
    });

    socket.on('get_scoresheet', (data) => {
        const code = socket.tournamentCode;
        if (!code || !data || !data.matchId) return;
        const t = getT(code);
        const match = t.allMatches[data.matchId];
        if (!match) {
            socket.emit('scoresheet_data', { success: false, matchId: data.matchId, message: '服务端未找到该场比赛记录' });
            return;
        }
        const hasSub = data.subIdx !== undefined && data.subIdx !== null && data.subIdx !== -1;
        if (hasSub && Array.isArray(match.subMatches) && match.subMatches[data.subIdx]) {
            const sm = match.subMatches[data.subIdx];
            socket.emit('scoresheet_data', {
                success: true,
                matchId: data.matchId,
                subIdx: data.subIdx,
                details: sm.details || '',
                finalScore: sm.score || `${sm.p1Sets || 0}:${sm.p2Sets || 0}`,
                scoresheetData: sm.scoresheetData || null,
                scoresheetHtml: sm.scoresheetHtml || null
            });
            return;
        }
        socket.emit('scoresheet_data', {
            success: true,
            matchId: data.matchId,
            subIdx: -1,
            details: match.details || match.setHistory || '',
            finalScore: match.setScore || `${match.p1Sets || 0}:${match.p2Sets || 0}`,
            p1: match.p1,
            p2: match.p2,
            title: match.matchType || '',
            scoresheetData: match.scoresheetData || null,
            scoresheetHtml: match.scoresheetHtml || null
        });
    });

    socket.on('request_all_scores', () => {
        const code = socket.tournamentCode;
        if (!code) return;
        sendScoreboardUpdate(code, true);
    });

    socket.on('disconnect', () => {
        for (let c in tournaments) {
            const t = tournaments[c];
            for (let mId in t.activeMatches) {
                if (t.activeMatches[mId] === socket.id) {
                    delete t.activeMatches[mId];
                    io.to(c).emit('match_occupied', { matchId: mId, locked: false });
                }
            }
        }
    });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, '0.0.0.0', () => {
    const interfaces = os.networkInterfaces();
    let localIP = '127.0.0.1';
    for (let devName in interfaces) {
        interfaces[devName].forEach((details) => {
            if (details.family === 'IPv4' && !details.internal) localIP = details.address;
        });
    }
    console.log('--------------------------------------');
    console.log('🚀 体育赛事管理系统 v3.0 已启动 (多租户隔离 & 高并发优化版)');
    console.log(`💻 管理端: http://${localIP}:${PORT}/index.html`);
    console.log(`📋 报名端: http://${localIP}:${PORT}/baoming.html?code=你的代码`);
    console.log(`🏸 裁判端: http://${localIP}:${PORT}/umpire.html?code=你的代码`);
    console.log(`📺 大屏幕: http://${localIP}:${PORT}/scoreboard.html?code=你的代码`);
    console.log('--------------------------------------');
});
