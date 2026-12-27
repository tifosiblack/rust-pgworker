import type { Task } from "@tifosiblack/pgworker";

const task: Task<{ text: string }> = async ({ text }, { job, addJob }) => {
    console.log(`chain ${text} attempt=${job.attempts} date=${job.run_at instanceof Date}`);
    const added = await addJob("nested/leaf", { text }, { priority: 3, jobKey: "leaf", maxAttempts: 7 });
    console.log(`added ${added.task_identifier} ${added.priority} ${added.key} ${added.max_attempts}`);
};
export default task;
