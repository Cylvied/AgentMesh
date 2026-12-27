use super::*;
use mesh_protocol::project::{Query, Read, PAGE, VERSION};
use mesh_store::project::handoff::Role;
use serde_json::{json, Value};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    pub text: String,
    pub token: Option<String>,
    pub(super) control: bool,
    pub(super) stop: Option<Arc<Choice>>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Panel {
    pub title: String,
    pub rows: Vec<Row>,
}
impl Panel {
    pub fn notice(text: &str) -> Self {
        let mut p = Self {
            title: "本机项目".into(),
            rows: vec![],
        };
        p.info(text);
        p
    }
    pub(super) fn info(&mut self, text: impl Into<String>) {
        self.rows.push(Row {
            text: text.into(),
            token: None,
            control: false,
            stop: None,
        });
    }
}

fn brief(s: &str) -> &str {
    s.get(..8).unwrap_or("—")
}
fn label_action(label: &str) -> &'static str {
    match label {
        "enroll" => "配对登记",
        "reserve" => "指定接任",
        "withdraw" => "撤回预留",
        "freeze" => "冻结交接",
        "abort" | "discard" => "取消交接",
        "stage" | "append" => "接收资料",
        "ready" => "资料备妥",
        "release" => "交权",
        "activate" => "接手",
        "confirm" => "接手确认",
        "register" => "建档",
        "designate" => "指定",
        "revoke" => "撤销",
        "pause" => "暂停",
        "resume" => "恢复",
        "seen" => "已读",
        "submit" => "人工登记",
        "cancelled" => "已取消",
        _ => "未知",
    }
}

impl<S: Seal> Controller<S> {
    fn status(&self, gate: Gate, hold: bool) -> &'static str {
        if hold {
            return "本机已挡住新增动作，请核对暂停或撤销回执";
        }
        if self.sharing.frozen() {
            return "历史待核实，新增动作已停止";
        }
        if gate.blocked {
            return "全局暂停，写入已停止";
        }
        let Ok(s) = self.state() else {
            return "项目不可用";
        };
        if let Some(c) = &s.control {
            match &c.role {
                Role::Managing if !self.reconciled() => return "等待两端核对归属，暂不开放管理",
                Role::Frozen(_) if self.waiting_for_cancel() => {
                    return "交权已中止，仍冻结，请核实取消"
                }
                Role::Frozen(_) => return "已冻结，等待对端备妥",
                Role::Released(_) => return "已交权，等待确认，不能回切",
                Role::Receiving(r) if r.ready => return "资料已备妥，尚未接手",
                Role::Receiving(_) => return "正在核对资料，尚未接手",
                Role::Reserved { .. } if self.live.is_none() => return "预留已失效，请撤回后重选",
                Role::Reserved { .. } if !self.connected() => return "尚未重连，可撤回本机预留",
                Role::Reserved { .. } if self.remote_leader().is_none() => {
                    return "原端主控不可用，请撤回预留后重选"
                }
                Role::Reserved { offer, .. }
                    if self.connected()
                        && self
                            .remote_leader()
                            .is_some_and(|l| l.tag() != offer.leader) =>
                {
                    return "原端记录有变化，请撤回后重选"
                }
                Role::Reserved { .. } => return "已预留，等原端交权",
                Role::Follower if !self.preparing && self.candidate_until.is_none() => {
                    return "只读副本，没有管理权"
                }
                _ => {}
            }
        }
        if s.paused && s.manages() {
            return "项目已暂停";
        }
        if !gate.start {
            return "仅查看，未允许创建 Codex 会话";
        }
        if self.preparing {
            return "正在核实新会话，请稍后重新打开菜单";
        }
        if self.candidate_until.is_some() {
            return "候选已核实，尚未指定";
        }
        if self.current() {
            return "会话在线，仅限本机登记";
        }
        if s.owner.is_some() {
            return "原会话离线，换人请先撤销";
        }
        "尚未指定主控"
    }

    pub(super) fn render(&mut self, gate: Gate, hold: bool) -> Result<Panel, Error> {
        let s = self.state()?;
        let rev = &s.version;
        let available = !hold && !gate.blocked && !s.paused && s.manages() && self.reconciled();
        let paired = s.control.as_ref();
        let role = paired.map(|v| &v.role);
        let authority = match role {
            None => "本机主控端",
            Some(Role::Managing) if !self.reconciled() => "归属待核对",
            Some(Role::Managing) => "本机管理",
            Some(Role::Frozen(_)) => "交接冻结",
            Some(Role::Released(_)) => "已交权",
            _ => "本机副本",
        };
        let count = s.reviews.len();
        let unread = s.reviews.iter().filter(|r| !r.seen).count();
        let mut panel = Panel {
            title: format!("{} · 待复核 {count} · 未读 {unread}", self.settings.folder),
            rows: vec![],
        };
        panel.info(format!(
            "{authority} · 项目 #{} · 修订 {} · 任期 {}",
            brief(&rev.project),
            rev.revision,
            rev.term
        ));
        if let Some(o) = &s.owner {
            panel.info(format!(
                "主控  Codex #{} · {}",
                brief(&o.thread),
                if self.current() {
                    "专属会话"
                } else {
                    "已离线"
                }
            ));
        }
        panel.info(self.status(gate, hold));
        if let (Some(c), Some(pair)) = (paired, &self.policy.pair) {
            let conn = if self.connected() {
                "在线"
            } else {
                "未核实连接"
            };
            let pause = if s.paused { "暂停" } else { "未暂停" };
            panel.info(format!("对端 {} · {conn} · 本机记录{pause}", pair.peer()));
            if c.pending_stop {
                panel.info("本机限制待送达，现管理端未确认，请核实");
            }
            match &c.role {
                Role::Managing => panel.info("仅交接管理权，保留暂停与待复核"),
                Role::Frozen(cut) | Role::Released(cut) => panel.info(format!(
                    "交接 #{} → {} #{} · 请勿合盖",
                    brief(&cut.transfer),
                    pair.peer(),
                    brief(&cut.offer.short)
                )),
                Role::Receiving(r) => panel.info(format!(
                    "交接 #{} · 已核对 {}/{} · 暂无管理权",
                    brief(&r.cut.transfer),
                    r.items.len(),
                    r.cut.leader.reviews
                )),
                Role::Reserved { offer, .. } => panel.info(format!(
                    "本机候选 Codex #{} · 尚无管理权",
                    brief(&offer.short)
                )),
                Role::Follower => {
                    if let Some(l) = self.remote_leader() {
                        panel.info(format!(
                            "对端主控 #{} · 任期 {} · 待复核 {} · {}",
                            l.primary,
                            l.term,
                            l.reviews,
                            if l.paused { "暂停" } else { "未暂停" }
                        ));
                    }
                    panel.info("本机列表只反映上次交接");
                }
            }
        }
        if let Some(line) = self.sharing.line() {
            panel.info(line);
        }
        if !self.message.is_empty()
            && !(matches!(role, Some(Role::Frozen(_)))
                && self.waiting_for_cancel()
                && self.message.starts_with("已冻结"))
        {
            panel.info(self.message.clone());
        }
        let mut choices = vec![];
        let mut add = |p: &mut Panel, text: String, action: Action| {
            // A local stop may make a preparation finish before the queued click arrives.
            // Keep the stop ticket across that redraw, only for this unchanged ownership,
            // revision and operation. Ordinary menu items still expire on every redraw.
            let operation = if action.restricts() {
                self.choices
                    .iter()
                    .find(|c| c.version == *rev && c.action == action)
                    .map(|c| c.operation.clone())
                    .unwrap_or_else(id)
            } else {
                id()
            };
            let choice = Choice {
                operation,
                version: rev.clone(),
                gate,
                action,
            };
            p.rows.push(Row {
                text,
                token: Some(choice.operation.clone()),
                control: choice.action.control(),
                stop: choice.action.restricts().then(|| Arc::new(choice.clone())),
            });
            choices.push(choice);
        };
        if !hold && !gate.blocked && gate.start {
            if let Some(offer) = self.pending_offer() {
                let peer = self.policy.pair.as_ref().ok_or(Error::Invalid)?.peer();
                add(
                    &mut panel,
                    format!("确认交给 {peer} 的 Codex #{}（备妥后交权）", offer.short),
                    Action::Give(offer.clone()),
                );
            }
            match role {
                Some(Role::Frozen(_)) => {
                    add(&mut panel, "核实尚未交权并取消本轮".into(), Action::Abort)
                }
                Some(Role::Reserved { .. }) => {
                    add(&mut panel, "撤回本机预留".into(), Action::Withdraw)
                }
                _ => {}
            }
        }
        if self.can_prepare()? && !hold && !gate.blocked && gate.start && !self.preparing {
            if let Some(l) = self
                .live
                .as_ref()
                .filter(|_| self.candidate_until.is_some())
            {
                let target = l.owner();
                panel.info("本机 · 新建的只读空会话 · 候选有效期 2 分钟");
                if let Some(leader) = self.remote_leader().filter(|_| !s.manages()) {
                    add(
                        &mut panel,
                        format!("指定 Codex #{} 接任（仅预留）", brief(&target.thread)),
                        Action::Reserve(target, leader.clone()),
                    );
                } else {
                    add(
                        &mut panel,
                        format!("指定 Codex #{} 为本机主控", brief(&target.thread)),
                        Action::Designate(target),
                    );
                }
                add(
                    &mut panel,
                    "放弃候选并关闭空会话".into(),
                    Action::DropCandidate,
                );
            } else {
                add(
                    &mut panel,
                    "准备专属 Codex 空会话（0 回合）".into(),
                    Action::Prepare,
                );
            }
        }
        if let Some(offer) = &self.settings.review_commit {
            if !s.reviews.iter().any(|r| r.commit == *offer) {
                panel.info("启动时提供的提交号 · 来源与内容未经核验");
                panel.info(offer.clone());
                if available && self.current() {
                    add(
                        &mut panel,
                        format!("人工登记 {} 待复核", brief(offer)),
                        Action::Submit(offer.clone()),
                    );
                }
            }
        }
        if count > 0 {
            panel.info("人工登记的索引 · 已读仍需复核");
            for r in s.reviews.iter().rev().skip(self.page).take(PAGE) {
                let line = format!("#{} · {}", r.number, brief(&r.commit));
                if r.seen {
                    panel.info(format!("{line} · 已读"));
                } else if available && self.current() {
                    add(
                        &mut panel,
                        format!("{line} · 标为已读"),
                        Action::Seen(r.number),
                    );
                } else {
                    panel.info(format!("{line} · 未读"));
                }
            }
            if self.page > 0 {
                add(
                    &mut panel,
                    "上一页".into(),
                    Action::Page(self.page.saturating_sub(PAGE)),
                );
            }
            if self.page + PAGE < count {
                add(&mut panel, "下一页".into(), Action::Page(self.page + PAGE));
            }
        }
        if !s.paused && (s.manages() || matches!(role, Some(Role::Frozen(_)))) {
            add(&mut panel, "暂停此项目".into(), Action::Pause);
        } else if s.paused && s.manages() && self.reconciled() && !hold && !gate.blocked {
            add(&mut panel, "恢复此项目（不派工）".into(), Action::Resume);
        }
        if let Some(o) = &s.owner {
            add(
                &mut panel,
                format!("撤销 Codex #{} 的指定", brief(&o.thread)),
                Action::Revoke,
            );
        }
        let r = s.operator_receipt();
        let title = if paired.is_some_and(|c| c.last_user.is_some()) {
            "核对最近人工回执"
        } else {
            "核对上次回执"
        };
        add(
            &mut panel,
            format!(
                "{title} · {} #{}",
                label_action(r.action),
                brief(&r.operation)
            ),
            Action::Check,
        );
        self.choices = choices;
        Ok(panel)
    }

    pub(super) fn check_last(&mut self) -> Result<(), Error> {
        let s = self.state()?;
        let r = self
            .journal
            .receipt(&s.version.project, &s.operator_receipt().operation)
            .ok_or(Error::Invalid)?;
        self.message = format!(
            "原回执 #{} · {} · 生效修订 {}",
            brief(&r.operation),
            label_action(r.action),
            r.effective.revision
        );
        Ok(())
    }
    /// Same-account, allowlisted metadata only. This endpoint never returns live click IDs,
    /// pending candidates or the pipe handle. Validate scope before looking up a receipt.
    pub(super) fn read(&self, q: Query, gate: Gate, hold: bool) -> Result<Value, Error> {
        if q.version != VERSION || q.folder != self.settings.folder {
            return Err(Error::Denied);
        }
        let s = self.state()?;
        let v = &s.version;
        let response = match q.read {
            Read::Status {} => json!({
                "project":v,"primary":s.owner.as_ref().map(|o|brief(&o.thread)),"live":self.current(),
                "local_only":s.control.is_none() && self.sharing.line().is_none(),"paused":s.paused,"global_pause":gate.blocked,
                "history":s.control.as_ref().map_or_else(||mesh_protocol::project_view::history(self.journal.device(),&v.project),|c|c.history.clone()),
                "handoff":s.control.as_ref().map(|c|json!({
                    "role":c.role.name(),"round":c.round,"online":self.connected(),
                    "management":s.manages() && self.reconciled(),"pending_stop":c.pending_stop,
                    "peer":self.policy.pair.as_ref().map(|p|p.peer()),"last_user":c.last_user
                })),
                "sharing":self.sharing.status(),
                "held":hold,"status":self.status(gate,hold),"feedback":self.message,
                "pending":s.reviews.len(),"unread":s.reviews.iter().filter(|r|!r.seen).count(),
                "last":s.last,"capabilities":["status","pending","receipt"],
            }),
            Read::Receipt { project, operation } if project == v.project => {
                let r = self
                    .journal
                    .receipt(&project, &operation)
                    .ok_or(Error::Denied)?;
                json!({"historical":r})
            }
            Read::Pending {
                project,
                revision,
                offset,
            } if project == v.project
                && revision == v.revision
                && offset.is_multiple_of(PAGE)
                && offset <= s.reviews.len() =>
            {
                let items: Vec<_> = s.reviews.iter().skip(offset).take(PAGE).collect();
                json!({"project":v,"offset":offset,"items":items})
            }
            _ => return Err(Error::Denied),
        };
        Ok(json!({"ok":true,"version":VERSION,"result":response}))
    }
}
