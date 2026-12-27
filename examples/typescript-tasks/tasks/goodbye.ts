import type { Task } from "pgworker";

const task: Task<{ name: string }> = ({ name }) => {
    console.log(`Goodbye, ${name}!`);
};

export default task;
