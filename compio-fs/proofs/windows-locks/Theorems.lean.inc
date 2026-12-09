namespace compio_fs.locks

theorem failed_cleanup_retryable (r : LockRecord)
    (hc : r.count ≠ 0) (hp : r.pending_acquisitions = 0)
    (hr : r.release_pending = false) (hd : r.owed_unlocks ≠ 0)
    (he : r.exclusive = true → r.exclusive_owed = true) :
    LockRecord.begin_cleanup r = (pure (some (r.offset, r.len), {r with release_pending := true}) : M _) ∧
    LockRecord.cleanup_failed {r with release_pending := true} = (pure r : M _) := by
  obtain ⟨o,l,c,x,p,b,xo,d⟩ := r; cases x <;>
    simp_all [LockRecord.begin_cleanup, LockRecord.cleanup_failed, usize] <;> grind

theorem clone_checks_ownership (r : LockRecord) :
    LockRecord.try_reserve_release r = (pure (if r.exclusive_owed = true ∨ r.count = r.owed_unlocks ∨
          r.pending_acquisitions ≠ 0 ∨ r.release_pending = true then (false, r)
          else (true, {r with release_pending := true})) : M _) := by
  cases hx : r.exclusive_owed <;> by_cases hc : r.count = r.owed_unlocks <;>
    by_cases hp : r.pending_acquisitions = 0 <;> cases hr : r.release_pending <;>
    simp [LockRecord.try_reserve_release, hx, hc, hp, hr, usize] <;> grind

#print axioms failed_cleanup_retryable
#print axioms clone_checks_ownership

end compio_fs.locks
