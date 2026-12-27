import type { Task } from "@tifosiblack/pgworker";

const task: Task = async (_payload, { addJob }) => {
    // @ts-expect-error a misspelled option
    await addJob("nested/leaf", {}, { priorty: 1 });
};
export default task;
