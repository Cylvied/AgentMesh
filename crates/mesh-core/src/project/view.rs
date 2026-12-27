use super::*;
use mesh_protocol::project::{Query, Read, PAGE, VERSION};
use serde_json::{json, Value};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    pub text: String,
    pub token: Option<String>,
    pub(super) control: bool,
    pub(super) stop: Option<Choice>,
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
        if s.paused {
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
        let available = !hold && !gate.blocked && !s.paused;
        let count = s.reviews.len();
        let unread = s.reviews.iter().filter(|r| !r.seen).count();
        let mut panel = Panel {
            title: format!("{} · 待复核 {count} · 未读 {unread}", self.settings.folder),
            rows: vec![],
        };
        panel.info(format!(
            "本机主控端 · 项目 #{} · 修订 {} · 任期 {}",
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
        if let Some(line) = self.sharing.line() {
            panel.info(line);
        }
        if !self.message.is_empty() {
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
                stop: choice.action.restricts().then(|| choice.clone()),
            });
            choices.push(choice);
        };
        if s.owner.is_none() && available && gate.start && !self.preparing {
            if let Some(l) = self
                .live
                .as_ref()
                .filter(|_| self.candidate_until.is_some())
            {
                let target = l.owner();
                panel.info("本机 · 新建的只读空会话 · 候选有效期 2 分钟");
                add(
                    &mut panel,
                    format!("指定 Codex #{} 为本机主控", brief(&target.thread)),
                    Action::Designate(target),
                );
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
        if !s.paused {
            add(&mut panel, "暂停此项目".into(), Action::Pause);
        } else if !hold && !gate.blocked {
            add(&mut panel, "恢复此项目（不派工）".into(), Action::Resume);
        }
        if let Some(o) = &s.owner {
            add(
                &mut panel,
                format!("撤销 Codex #{} 的指定", brief(&o.thread)),
                Action::Revoke,
            );
        }
        let r = &s.last;
        add(
            &mut panel,
            format!(
                "核对上次回执 · {} #{}",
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
            .receipt(&s.version.project, &s.last.operation)
            .ok_or(Error::Invalid)?;
        self.message = format!(
            "原回执 #{} · {} · 生效修订 {}",
            brief(&r.operation),
            label_action(r.action),
            r.effective.revision
        );
        Ok(())
    }
    /// Same-account, allowlisted metadata only. This endpoint never returns click IDs,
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
                "local_only":self.sharing.line().is_none(),"paused":s.paused,"global_pause":gate.blocked,
                "history":mesh_protocol::project_view::history(self.journal.device(),&v.project),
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
