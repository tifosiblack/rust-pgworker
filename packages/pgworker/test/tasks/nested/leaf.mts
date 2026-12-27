import type { Task } from "pgworker";

const task: Task<{ text: string }> = ({ text }) => {
    console.log(`leaf ${text}`);
};
export default task;
