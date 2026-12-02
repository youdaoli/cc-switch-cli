use super::*;

mod dialogs;
mod mcp_key_value;
mod pickers;
mod views;

impl App {
    pub(crate) fn on_overlay_key(&mut self, key: KeyEvent, data: &UiData) -> Action {
        if let Overlay::CodexAggregation {
            selected,
            default,
            members,
            active,
            dirty,
            ..
        } = &mut self.overlay
        {
            let rows = &data.providers.rows;
            let row = rows.get(*selected);
            return match key.code {
                KeyCode::Esc => {
                    self.close_overlay();
                    Action::None
                }
                KeyCode::Up => {
                    *selected = selected.saturating_sub(1);
                    Action::None
                }
                KeyCode::Down => {
                    *selected = (*selected + 1).min(rows.len().saturating_sub(1));
                    Action::None
                }
                KeyCode::Char('d') => {
                    if let Some(row) = row {
                        if default.as_ref() != Some(&row.id) {
                            members.retain(|id| id != &row.id);
                            *default = Some(row.id.clone());
                            *dirty = true;
                        }
                    }
                    Action::None
                }
                KeyCode::Char(' ') => {
                    if let Some(row) = row.filter(|row| Some(&row.id) != default.as_ref()) {
                        if let Some(index) = members.iter().position(|id| id == &row.id) {
                            members.remove(index);
                        } else {
                            members.push(row.id.clone());
                        }
                        *dirty = true;
                    }
                    Action::None
                }
                KeyCode::Enter => match default.clone() {
                    Some(default) if !members.is_empty() => Action::CodexAggregationSave {
                        default,
                        members: members.clone(),
                    },
                    _ => {
                        self.push_toast(
                            crate::t!(
                                "Choose a default and at least one additional provider",
                                "请选择默认供应商及至少一个额外成员"
                            ),
                            ToastKind::Warning,
                        );
                        Action::None
                    }
                },
                KeyCode::Char('a') if *active => Action::CodexAggregationEnable(false),
                KeyCode::Char('a') if *dirty => {
                    self.push_toast(
                        crate::t!("Save the provider list first", "请先保存供应商名单"),
                        ToastKind::Warning,
                    );
                    Action::None
                }
                KeyCode::Char('a') => {
                    self.overlay = Overlay::Confirm(ConfirmOverlay {
                        title: crate::t!("Enable Codex aggregation?", "启用 Codex 聚合？").into(),
                        message: crate::cli::commands::proxy::aggregation_context_notice().into(),
                        action: ConfirmAction::CodexAggregationEnable,
                    });
                    Action::None
                }
                _ => Action::None,
            };
        }

        if let Some(action) = self.handle_overlay_edit_shortcut(key, data) {
            return action;
        }

        if let Some(action) = self.handle_dialog_overlay_key(key, data) {
            return action;
        }

        if let Some(action) = self.handle_view_overlay_key(key, data) {
            return action;
        }

        if let Some(action) = self.handle_mcp_key_value_overlay_key(key) {
            return action;
        }

        if let Some(action) = self.handle_picker_overlay_key(key, data) {
            return action;
        }

        Action::None
    }
}
