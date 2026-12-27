import type { Task } from "@tifosiblack/pgworker";

const task: Task<{ name: string }> = async ({ name }, { addJob }) => {
    console.log(`Hello, ${name}!`);
    // Runs 10 seconds later. Greeting again before that postpones it, thanks to the key.
    await addJob(
        "goodbye",
        { name },
        { runAt: new Date(Date.now() + 10_000), jobKey: `goodbye:${name}` },
    );
};

export default task;
