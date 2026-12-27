import type { Task } from "@tifosiblack/pgworker";

const task: Task<{ ms: number }> = async ({ ms }) => {
    console.log("slow started");
    await new Promise((resolve) => setTimeout(resolve, ms));
    console.log("slow finished");
};
export default task;
