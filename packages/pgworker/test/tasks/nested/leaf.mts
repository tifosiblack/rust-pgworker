import type { Task } from "@tifosiblack/pgworker";

const task: Task<{ text: string }> = ({ text }) => {
    console.log(`leaf ${text}`);
};
export default task;
